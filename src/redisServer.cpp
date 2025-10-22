#include "include/redisServer.hpp"
#include "include/respParser.hpp"
#include <algorithm>
#include <arpa/inet.h>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <fcntl.h>
#include <iostream>
#include <netinet/in.h>
#include <stdexcept>
#include <string>
#include <sys/socket.h>
#include <sys/types.h>
#include <unistd.h>
#include <variant>
#include <vector>

RedisServer::RedisServer(int port_) : port(port_) {};

void RedisServer::start() {
  setup_server_socket();

  fd_set read_fds;
  int max_fd = server_fd;

  std::vector<int> client_fds;

  std::cout << "Server listening on port " << port << "...\n";

  while (true) {
    FD_ZERO(&read_fds);
    FD_SET(server_fd, &read_fds);
    for (int fd : client_fds)
      FD_SET(fd, &read_fds);

    int activity = select(max_fd + 1, &read_fds, nullptr, nullptr, nullptr);
    if (activity < 0) {
      std::cerr << "select() error\n";
      continue;
    }

    // New client connection
    if (FD_ISSET(server_fd, &read_fds)) {
      int client_fd = accept_client();
      if (client_fd >= 0) {
        client_fds.push_back(client_fd);
        max_fd = std::max(max_fd, client_fd);
        std::cout << "New client connected: FD=" << client_fd << "\n";
      }
    }

    // Handle existing clients
    for (auto it = client_fds.begin(); it != client_fds.end();) {
      int fd = *it;
      if (FD_ISSET(fd, &read_fds)) {
        if (!handle_client(fd)) {
          std::cout << "Client disconnected: FD=" << fd << "\n";
          close(fd);
          it = client_fds.erase(it);
          continue;
        }
      }
      ++it;
    }
  }
}

void RedisServer::setup_server_socket() {
  server_fd = socket(AF_INET, SOCK_STREAM, 0);
  if (server_fd < 0) {
    std::cerr << "Failed to create socket\n";
    exit(1);
  }

  int reuse = 1;
  setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse));

  struct sockaddr_in server_addr{};
  server_addr.sin_family = AF_INET;
  server_addr.sin_addr.s_addr = INADDR_ANY;
  server_addr.sin_port = htons(port);

  if (bind(server_fd, (struct sockaddr *)&server_addr, sizeof(server_addr)) <
      0) {
    std::cerr << "Bind failed\n";
    exit(1);
  }

  if (listen(server_fd, 5) < 0) {
    std::cerr << "Listen failed\n";
    exit(1);
  }
}

int RedisServer::accept_client() {
  struct sockaddr_in client_addr{};
  socklen_t addr_len = sizeof(client_addr);
  int client_fd = accept(server_fd, (struct sockaddr *)&client_addr, &addr_len);
  if (client_fd < 0) {
    std::cerr << "Accept failed\n";
  }
  return client_fd;
}

// Returns true if client still connected, false if disconnected
bool RedisServer::handle_client(int client_fd) {
  char buffer[1024] = {0};
  int bytes = recv(client_fd, buffer, sizeof(buffer) - 1, 0);
  if (bytes <= 0)
    return false; // disconnected

  buffer[bytes] = '\0';
  std::string request(buffer);

  std::cout << "Received from FD=" << client_fd << ": " << request;

  std::string response;
  std::vector<std::string> request_array = RESPParser::parse_resp(request);
  if (request_array.size() <= 0)
    throw std::runtime_error("Malformed request");
  if (request_array[0] == "PING") {
    if (request_array.size() > 1) {
      if (request_array.size() == 2) {
        response = RESPParser::bulk_string(request_array[1]);
      } else {
        response =
            RESPParser::error_string("Wrong number of arguments for command");
      }
    } else {
      response = RESPParser::simple_string("PONG");
    }
  } else if (request_array[0] == "ECHO") {
    if (request_array.size() == 2) {
      response = RESPParser::bulk_string(request_array[1]);
    } else {
      response =
          RESPParser::error_string("Wrong number of arguments for command");
    }
  } else if (request_array[0] == "SET") {
    if (request_array.size() != 3 && request_array.size() != 5) {
      response =
          RESPParser::error_string("Wrong number of arguments for command");
    } else {
      std::string key = request_array[1];
      std::string value = request_array[2];
      std::chrono::milliseconds ttl_ms{-1};
      if (request_array.size() == 5) {
        std::string option = request_array[3];
        if (option == "EX") {
          ttl_ms =
              std::chrono::milliseconds(std::stoi(request_array[4]) * 1000);
        } else if (option == "PX") {
          ttl_ms = std::chrono::milliseconds(std::stoi(request_array[4]));
        }
      }
      if (set(key, value, ttl_ms)) {
        response = RESPParser::simple_string("OK");
      } else {
        response = RESPParser::error_string("Unable to set value");
      }
    }
  } else if (request_array[0] == "GET") {
    if (request_array.size() > 2) {
      response =
          RESPParser::error_string("Wrong number of arguments for command");
    } else {
      if (auto val = get(request_array[1])) {
        response = RESPParser::bulk_string(val.value());
      } else {
        response = RESPParser::null_string();
      }
    }
  } else if (request_array[0] == "RPUSH") {
    if (request_array.size() < 3) {
      response =
          RESPParser::error_string("Wrong number of arguments for command");
    } else {
      int resp;
      if (request_array.size() == 3) {
        resp =
            rpush(request_array[1], std::vector<std::string>{request_array[2]});
      } else {
        resp = rpush(request_array[1],
                     std::vector<std::string>(request_array.begin() + 2,
                                              request_array.end()));
      }
      if (resp == -1) {
        response =
            RESPParser::error_string("Some Error occured in the RPUSH command");
      } else {
        response = RESPParser::number(resp);
      }
    }
  } else if (request_array[0] == "LPUSH") {
    if (request_array.size() < 3) {
      response =
          RESPParser::error_string("Wrong number of arguments for command");
    } else {
      int resp;
      if (request_array.size() == 3) {
        resp =
            lpush(request_array[1], std::vector<std::string>{request_array[2]});
      } else {
        resp = lpush(request_array[1],
                     std::vector<std::string>(request_array.begin() + 2,
                                              request_array.end()));
      }
      if (resp == -1) {
        response =
            RESPParser::error_string("Some Error occured in the RPUSH command");
      } else {
        response = RESPParser::number(resp);
      }
    }
  } else if (request_array[0] == "LRANGE") {
    if (request_array.size() != 4) {
      response =
          RESPParser::error_string("Wrong number of arguments for command");
    } else {
      int start = std::stoi(request_array[2]);
      int end = std::stoi(request_array[3]);

      response = RESPParser::array(lrange(request_array[1], start, end));
    }
  } else if (request_array[0] == "LLEN") {
    if (request_array.size() != 2) {
      response =
          RESPParser::error_string("Wrong number of arguments for command");
    } else {
      response = RESPParser::number(llen(request_array[1]));
    }
  } else if (request_array[0] == "LPOP") {
    if (request_array.size() != 2 && request_array.size() != 3) {
      response =
          RESPParser::error_string("Wrong number of arguments for command");
    } else {
      if (request_array.size() == 2) {
        if (auto val = lpop(request_array[1], 1)) {
          response = RESPParser::bulk_string(val.value()[0]);
        } else {
          response = RESPParser::null_string();
        }
      } else {
        if (auto val = lpop(request_array[1], std::stoi(request_array[2]))) {
          response = RESPParser::array(val.value());
        } else {
          response = RESPParser::null_string();
        }
      }
    }
  } else {
    response = "-ERR unknown command\r\n";
  }

  send(client_fd, response.c_str(), response.size(), 0);
  return true;
}

bool RedisServer::set(const std::string &key, const std::string &value,
                      std::chrono::milliseconds ttl_ms) {
  try {
    StoreValue entity;
    entity.value = value;
    if (ttl_ms.count() > 0) {
      entity.ttl_ms = std::chrono::steady_clock::now() + ttl_ms;
    } else {
      entity.ttl_ms = std::nullopt;
    }
    store[key] = entity;
    return true;
  } catch (const std::exception &e) {
    // You can log the error here if you want
    std::cerr << "Error in set(): " << e.what() << "\n";
    return false;
  }
}

std::optional<std::string> RedisServer::get(std::string key) {
  auto it = store.find(key);
  if (it == store.end())
    return std::nullopt;

  auto &entry = it->second;
  if (entry.ttl_ms && std::chrono::steady_clock::now() > *entry.ttl_ms) {
    // Expired
    store.erase(it);
    return std::nullopt;
  }

  if (std::holds_alternative<std::string>(entry.value))
    return std::get<std::string>(entry.value);
  else
    return std::nullopt;
}

int RedisServer::rpush(const std::string &key,
                       const std::vector<std::string> &values) {
  try {
    StoreValue &entry = store[key]; // default-constructs Entry if missing

    // Convert to list if not already a list
    if (!std::holds_alternative<std::deque<std::string>>(entry.value)) {
      entry.value = std::deque<std::string>{};
    }

    auto &dq = std::get<std::deque<std::string>>(entry.value);
    for (const auto &v : values)
      dq.push_back(v);

    return dq.size();
  } catch (const std::exception &e) {
    std::cerr << "Error Occured in RPUSH: " << e.what() << std::endl;
    return -1;
  }
}

int RedisServer::lpush(const std::string &key,
                       const std::vector<std::string> &values) {
  try {
    StoreValue &entry = store[key]; // default-constructs Entry if missing

    // Convert to list if not already a list
    if (!std::holds_alternative<std::deque<std::string>>(entry.value)) {
      entry.value = std::deque<std::string>{};
    }

    auto &dq = std::get<std::deque<std::string>>(entry.value);
    for (auto it = values.begin(); it != values.end(); ++it) {
      dq.push_front(*it);
    }

    return dq.size();
  } catch (const std::exception &e) {
    std::cerr << "Error Occured in LPUSH: " << e.what() << std::endl;
    return -1;
  }
}

std::vector<std::string> RedisServer::lrange(const std::string &key, int start,
                                             int end) {
  StoreValue &entry = store[key];
  std::vector<std::string> response;
  if (!std::holds_alternative<std::deque<std::string>>(entry.value)) {
    return response;
  }

  std::deque<std::string> value =
      std::get<std::deque<std::string>>(entry.value);
  std::cout << "start: " << start << " end: " << end
            << " size: " << value.size() << std::endl;
  start = (start >= 0) ? start : std::max(0, (int)(start + value.size()));
  end = (end >= 0) ? end : std::max(0, (int)(end + value.size()));
  std::cout << "start: " << start << " end: " << end << std::endl;
  if (start >= value.size())
    return response;
  if (end >= value.size())
    end = value.size() - 1;
  if (start > end)
    return response;
  for (int i = start; i < end + 1; i++) {
    response.push_back(value[i]);
  }

  return response;
}

int RedisServer::llen(const std::string &key) {
  StoreValue &entry = store[key];
  if (!std::holds_alternative<std::deque<std::string>>(entry.value)) {
    return 0;
  }

  auto &vec = std::get<std::deque<std::string>>(entry.value);
  return vec.size();
}

std::optional<std::vector<std::string>>
RedisServer::lpop(const std::string &key, int ele_to_pop) {
  auto it = store.find(key);
  if (it == store.end())
    return std::nullopt;

  auto &entry = it->second;
  if (!std::holds_alternative<std::deque<std::string>>(entry.value))
    return std::nullopt;

  auto &dq = std::get<std::deque<std::string>>(entry.value);
  if (dq.empty())
    return std::nullopt;

  std::vector<std::string> response;
  std::string val;
  for (int i = 0; i < ele_to_pop; i++) {
    val = dq.front();
    dq.pop_front();
    response.push_back(val);
  }
  return response;
}
