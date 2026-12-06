#include "include/redisServer.hpp"
#include "include/logger_macro.hpp"
#include "include/pubSubManager.hpp"
#include "include/redisPersistence.hpp"
#include "include/redisStore.hpp"
#include "include/replicationManager.hpp"
#include "include/respParser.hpp"
#include "include/utils.hpp"
#include <algorithm>
#include <arpa/inet.h>
#include <bits/types/struct_timeval.h>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstring>
#include <exception>
#include <fcntl.h>
#include <iostream>
#include <netinet/in.h>
#include <stdexcept>
#include <string>
#include <sys/select.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <tuple>
#include <unistd.h>
#include <unordered_set>
#include <utility>
#include <vector>

RedisServer::RedisServer(int port_, RedisStore& store_, ReplicationManager& repl_,
                         RedisPersistence& persist_, PubSubManager& pubSub_)
    : port(port_), redisStore(store_), repl(repl_), persist(persist_), pubSub(pubSub_),
      role(ServerRole::MASTER) {
    master_repl_id = "8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb";
    master_repl_offset = 0;
    default_user = "default";
    uint32_t flag = flag_value.at("nopass");
    AuthDetails details = {flag, ""};
    user_auth_details[default_user] = details;
};

void RedisServer::start() {
    auto db_state = persist.loadDataset();
    for (const auto& [key, val, time_out] : db_state) {
        redisStore.set(key, val, std::chrono::milliseconds{time_out});
    }
    setup_server_socket();
    if (role == ServerRole::SLAVE) {
        repl.connectToMaster(master_port.first, master_port.second);
        repl.setCommandCallback([this](std::string& rawCmd) {
            LOG_DEBUG("[Replication] Command from master: ", rawCmd);
            if (rawCmd.empty())
                return;
            if (rawCmd[0] == '+') {
                size_t pos = rawCmd.find("\r\n");
                if (pos == std::string::npos) {
                    rawCmd.clear();
                    return;
                }
                rawCmd = rawCmd.substr(pos + 2);
            }
            if (!rawCmd.empty() && rawCmd[0] == '$') {
                // RDB transfer: $<len>\r\n<len bytes> (no trailing CRLF)
                size_t crlf = rawCmd.find("\r\n");
                if (crlf == std::string::npos) {
                    rawCmd.clear();
                    return;
                }
                size_t rdb_len = 0;
                try {
                    rdb_len = std::stoul(rawCmd.substr(1, crlf - 1));
                } catch (...) {
                    rawCmd.clear();
                    return;
                }
                size_t total = crlf + 2 + rdb_len;
                LOG_INFO("Received RDB snapshot of ", std::to_string(rdb_len), " bytes");
                if (total >= rawCmd.size()) {
                    rawCmd.clear();
                    return;
                }
                rawCmd = rawCmd.substr(total);
                LOG_INFO("new rawCmd: ", rawCmd.size(), " : ", rawCmd);
            }
            if (!rawCmd.empty() && rawCmd[0] == '*') {

                try {
                    std::vector<std::vector<std::string>> request_arrays =
                        RESPParser::parse_multi_resp(rawCmd);
                    for (const auto request_array : request_arrays) {
                        std::string response = execute_command(
                            repl.getFd(), request_array); // Execute like normal client cmd
                        LOG_INFO("Slave response: ", response);
                        if (request_array[0] == "REPLCONF" && request_array[1] == "GETACK") {
                            send(repl.getFd(), response.c_str(), response.size(), 0);
                        }
                        int offset = 1 + std::to_string(request_array.size()).size() + 2;
                        for (const auto ele : request_array) {
                            offset += 1 + std::to_string(ele.size()).size() + 2 + ele.size() + 2;
                        }
                        master_repl_offset += offset;
                    }
                } catch (const std::exception& e) {
                    LOG_ERROR("Failed to parse master command: ", rawCmd, " => ", e.what());
                }
            }
            rawCmd.clear();
        });
    }

    fd_set read_fds;
    int max_fd = server_fd;

    std::vector<int> client_fds;

    LOG_INFO("Server listening on port: ", port);
    int master_fd = repl.getFd();
    while (true) {

        FD_ZERO(&read_fds);
        FD_SET(server_fd, &read_fds);

        if (role == ServerRole::SLAVE && master_fd > 0) {
            FD_SET(master_fd, &read_fds);
            LOG_INFO("Added master_fd");
            max_fd = std::max(max_fd, master_fd);
        }

        for (int fd : client_fds) {
            FD_SET(fd, &read_fds);
        }
        timeval tv{1, 0};

        int activity = select(max_fd + 1, &read_fds, nullptr, nullptr, &tv);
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
                LOG_INFO("New client connected: FD=", client_fd);
                AuthDetails details = user_auth_details[default_user];
                if (details.flags & flag_value.at("nopass")) {
                    client_auth[client_fd] = default_user;
                } else {
                    client_auth[client_fd] = "";
                }
            }
        }

        // Handle existing clients
        for (auto it = client_fds.begin(); it != client_fds.end();) {
            int fd = *it;
            if (FD_ISSET(fd, &read_fds)) {
                auto client_state_fd = client_state.find(fd);
                if (client_state_fd != client_state.end() &&
                    client_state_fd->second.block_type != BlockType::NONE) {
                    it++;
                    continue;
                }
                if (!handle_client(fd)) {
                    LOG_INFO("Client disconnected: FD=", fd);
                    close(fd);
                    it = client_fds.erase(it);
                    client_state.erase(fd);
                    continue;
                }
            }
            ++it;
        }

        if (role == ServerRole::SLAVE && master_fd > 0 && FD_ISSET(master_fd, &read_fds)) {
            repl.handleMasterIO();
            LOG_INFO("[Slave] State: ", repl.getState());
        }

        check_blocked_clients_timeout();
    }
}

void RedisServer::setup_master_server(const std::string& master) {
    size_t space = master.find(" ");
    if (space == std::string::npos) {
        master_port = {"", -1};
        return;
    }
    std::string host = master.substr(0, space);
    std::string port = master.substr(space + 1);
    master_port = {host, std::stoi(port)};
    role = ServerRole::SLAVE;
    LOG_INFO("Master server host: ", host, " port: ", port);
}

void RedisServer::setup_server_socket() {
    server_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (server_fd < 0) {
        LOG_ERROR("Failed to create socket");
        exit(1);
    }

    int reuse = 1;
    setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse));

    struct sockaddr_in server_addr{};
    server_addr.sin_family = AF_INET;
    server_addr.sin_addr.s_addr = INADDR_ANY;
    server_addr.sin_port = htons(port);

    if (bind(server_fd, (struct sockaddr*) &server_addr, sizeof(server_addr)) < 0) {
        LOG_ERROR("Bind failed");
        exit(1);
    }

    if (listen(server_fd, 5) < 0) {
        LOG_ERROR("Listen failed");
        exit(1);
    }
}

int RedisServer::accept_client() {
    struct sockaddr_in client_addr{};
    socklen_t addr_len = sizeof(client_addr);
    int client_fd = accept(server_fd, (struct sockaddr*) &client_addr, &addr_len);
    if (client_fd < 0) {
        LOG_ERROR("Accept failed");
    }

    return client_fd;
}

// Returns true if client still connected, false if disconnected
bool RedisServer::handle_client(int client_fd) {
    char buffer[2048] = {0};
    int bytes = recv(client_fd, buffer, sizeof(buffer) - 1, 0);
    if (bytes <= 0)
        return false; // disconnected

    client_state[client_fd].recv_buffer.append(buffer, bytes);

    // Process every complete RESP frame; keep any partial frame buffered for
    // the next read so commands split across recv() calls are not lost.
    while (true) {
        std::string& pending = client_state[client_fd].recv_buffer;
        size_t frame_len = 0;
        try {
            frame_len = RESPParser::complete_frame_length(pending);
        } catch (...) {
            frame_len = 0;
        }
        if (frame_len == 0)
            break;

        std::string request = pending.substr(0, frame_len);
        pending.erase(0, frame_len);
        process_client_command(client_fd, request);
    }

    return true;
}

void RedisServer::process_client_command(int client_fd, const std::string& request) {
    LOG_INFO("Received from FD=", client_fd, ": ", request);

    std::string response;
    std::vector<std::string> request_array;
    try {
        request_array = RESPParser::parse_resp(request);
    } catch (const std::exception& e) {
        LOG_ERROR("Failed to parse request from FD=", client_fd, ": ", e.what());
        return;
    }
    if (request_array.empty())
        return;

    if (is_write_command(request_array[0]) && slave_fds.size() > 0) {
        for (const auto [fd, state] : slave_fds) {
            LOG_INFO("Propogating to slave fd: ", std::to_string(fd));
            send(fd, request.c_str(), request.size(), 0);
        }
    }

    ClientState& state = client_state[client_fd];
    if (state.multi) {
        if (request_array[0] != "EXEC" && request_array[0] != "DISCARD") {
            state.commands.push_back(request_array);
            response = RESPParser::simple_string("QUEUED");
            send(client_fd, response.c_str(), response.size(), 0);
            return;
        }
    }

    if (state.is_subscribed) {
        response = execute_command_sub_mode(client_fd, request_array);
        send(client_fd, response.c_str(), response.size(), 0);
        return;
    }

    if (request_array[0] == "info" || request_array[0] == "INFO") {
        std::string temp = "role:" + role_map.at(role) + "\n";
        temp += "master_replid:" + master_repl_id + "\n";
        temp += "master_repl_offset:" + std::to_string(master_repl_offset);
        response = RESPParser::bulk_string(temp);
    } else if (request_array[0] == "REPLCONF") {
        if (request_array[1] == "GETACK" || request_array[1] == "getack") {
            response = RESPParser::array({"REPLCONF", "ACK", std::to_string(master_repl_offset)});
        } else if (request_array[1] == "ACK") {
            LOG_INFO("Got REPLCONF ACK <value>", std::stoi(request_array[2]));
            slave_fds[client_fd].repl_offset = std::stoi(request_array[2]);
            LOG_INFO("repl_offset: ", std::stoi(request_array[2]));
            return;
        } else {
            response = RESPParser::simple_string("OK");
        }
        LOG_INFO("REPLConf: ", response);
    } else if (request_array[0] == "PSYNC") {
        master_repl_offset = 0;
        response = RESPParser::simple_string("FULLRESYNC " + master_repl_id + " " +
                                             std::to_string(master_repl_offset));

        std::string hex_str = "524544495330303131fa0972656469732d76657205372e322e30fa0a72656469732d"
                              "62697473c040fa056374696d65c26d08bc65fa08757365642d6d656dc2b0c41000fa"
                              "08616f662d62617365c000fff06e3bfec0ff5aa2";
        std::string bin = hex_to_binary(hex_str);
        send(client_fd, response.c_str(), response.size(), 0);
        LOG_INFO("Bin RDB file: ", bin);
        response = "$" + std::to_string(bin.size()) + "\r\n" + bin;
        SlaveState state = {client_fd, "", (size_t) master_repl_offset, false};
        slave_fds[client_fd] = state;
    } else {
        response = execute_command(client_fd, request_array);
    }
    if (is_write_command(request_array[0]))
        master_repl_offset += request.size();

    send(client_fd, response.c_str(), response.size(), 0);
}

std::string RedisServer::execute_command(int client_fd, std::vector<std::string> request_array) {
    std::string response;
    if (request_array.size() <= 0)
        throw std::runtime_error("Malformed request");
    if (request_array[0] == "PING") {
        if (request_array.size() > 1) {
            if (request_array.size() == 2) {
                response = RESPParser::bulk_string(request_array[1]);
            } else {
                response = RESPParser::error_string("Wrong number of arguments for command");
            }
        } else {
            response = RESPParser::simple_string("PONG");
        }
    } else if (request_array[0] == "ECHO") {
        if (request_array.size() == 2) {
            response = RESPParser::bulk_string(request_array[1]);
        } else {
            response = RESPParser::error_string("Wrong number of arguments for command");
        }
    } else if (request_array[0] == "SET") {
        if (request_array.size() != 3 && request_array.size() != 5) {
            response = RESPParser::error_string("Wrong number of arguments for command");
        } else {
            std::string key = request_array[1];
            std::string value = request_array[2];
            std::chrono::milliseconds ttl_ms{-1};
            if (request_array.size() == 5) {
                std::string option = request_array[3];
                if (option == "EX") {
                    ttl_ms = std::chrono::milliseconds(std::stoi(request_array[4]) * 1000);
                } else if (option == "PX") {
                    ttl_ms = std::chrono::milliseconds(std::stoi(request_array[4]));
                }
            }
            if (redisStore.set(key, value, ttl_ms)) {
                response = RESPParser::simple_string("OK");
            } else {
                response = RESPParser::error_string("Unable to set value");
            }
        }
    } else if (request_array[0] == "GET") {
        if (request_array.size() > 2) {
            response = RESPParser::error_string("Wrong number of arguments for command");
        } else {
            if (auto val = redisStore.get(request_array[1])) {
                response = RESPParser::bulk_string(val.value());
            } else {
                response = RESPParser::null_string();
            }
        }
    } else if (request_array[0] == "RPUSH") {
        if (request_array.size() < 3) {
            response = RESPParser::error_string("Wrong number of arguments for command");
        } else {
            int resp;
            const std::string& key = request_array[1];
            resp = redisStore.rpush(
                request_array[1],
                std::vector<std::string>(request_array.begin() + 2, request_array.end()));

            if (resp == -1) {
                response = RESPParser::error_string("Some Error occured in the RPUSH command");
            } else {
                response = RESPParser::number(resp);
                check_blocked_clients(client_fd, key);
            }
        }
    } else if (request_array[0] == "LPUSH") {
        if (request_array.size() < 3) {
            response = RESPParser::error_string("Wrong number of arguments for command");
        } else {
            int resp;
            const std::string& key = request_array[1];
            resp = redisStore.lpush(
                key, std::vector<std::string>(request_array.begin() + 2, request_array.end()));

            if (resp == -1) {
                response = RESPParser::error_string("Some Error occured in the RPUSH command");
            } else {
                response = RESPParser::number(resp);
                check_blocked_clients(client_fd, key);
            }
        }
    } else if (request_array[0] == "LRANGE") {
        if (request_array.size() != 4) {
            response = RESPParser::error_string("Wrong number of arguments for command");
        } else {
            int start = std::stoi(request_array[2]);
            int end = std::stoi(request_array[3]);

            response = RESPParser::array(redisStore.lrange(request_array[1], start, end));
        }
    } else if (request_array[0] == "LLEN") {
        if (request_array.size() != 2) {
            response = RESPParser::error_string("Wrong number of arguments for command");
        } else {
            response = RESPParser::number(redisStore.llen(request_array[1]));
        }
    } else if (request_array[0] == "LPOP") {
        if (request_array.size() != 2 && request_array.size() != 3) {
            response = RESPParser::error_string("Wrong number of arguments for command");
        } else {
            std::string key = request_array[1];
            int ele_to_pop = request_array.size() == 2 ? 1 : std::stoi(request_array[2]);

            if (auto val = redisStore.lpop(key, ele_to_pop)) {

                response = ele_to_pop == 1 ? RESPParser::bulk_string(val.value()[0])
                                           : RESPParser::array(val.value());
            } else {
                response = RESPParser::null_string();
            }
        }
    } else if (request_array[0] == "BLPOP") {
        if (request_array.size() != 3) {
            response = RESPParser::error_string("Wrong number of arguments for command");
        } else {
            const std::string key = request_array[1];
            double timeout_seconds = 0.0;
            try {
                timeout_seconds = std::stod(request_array[2]);
                auto val = redisStore.blpop(key, timeout_seconds);
                if (val.has_value()) {
                    response = RESPParser::array({key, val.value()});
                } else {
                    LOG_INFO("Client: ", client_fd, " key: ", key, " is added to blocked");
                    client_state[client_fd] = {client_fd,
                                               key,
                                               {0, 0},
                                               timeout_seconds,
                                               std::chrono::steady_clock::now(),
                                               BlockType::BLPOP};
                    blocked_clients[key].push_back(client_fd);
                    return "";
                }
            } catch (...) {
                response = RESPParser::error_string("Invalid timeout value for BLPOP");
            }
        }
    } else if (request_array[0] == "TYPE") {
        if (request_array.size() != 2) {
            response = RESPParser::error_string("Wrong number of arguments for command");
        } else {
            const std::string& key = request_array[1];
            switch (redisStore.type(key)) {
            case 1:
                response = RESPParser::simple_string("string");
                break;
            case 2:
                response = RESPParser::simple_string("stream");
                break;
            case 3:
                response = RESPParser::simple_string("list");
                break;
            case 4:
                response = RESPParser::simple_string("zset");
                break;
            default:
                response = RESPParser::simple_string("none");
            }
        }
    } else if (request_array[0] == "XADD") {
        if ((request_array.size() - 1) % 2 != 0) {
            response = RESPParser::error_string("Wrong number of argument for command");
        } else {
            const std::string& key = request_array[1];
            const std::string& id = request_array[2];
            std::deque<std::pair<std::string, std::string>> fields;
            for (int i = 3; i < request_array.size(); i += 2) {
                fields.push_back({request_array[i], request_array[i + 1]});
            }

            auto [success, reason] = redisStore.xadd(key, id, fields);
            if (success) {
                response = RESPParser::bulk_string(reason);
                check_blocked_clients(client_fd, key);
            } else {
                response = RESPParser::error_string(reason);
            }
        }
    } else if (request_array[0] == "XRANGE") {
        if (request_array.size() != 4) {
            response = RESPParser::error_string("Wrong number of argument for command");
        } else {
            const std::string& key = request_array[1];
            const std::string& start_val = request_array[2];
            const std::string& end_val = request_array[3];
            try {
                auto response_array = redisStore.xrange(key, start_val, end_val);

                response = RESPParser::stream(response_array);
            } catch (std::exception e) {
                response = RESPParser::error_string(e.what());
            }
        }
    } else if (request_array[0] == "XREAD") {
        if (request_array.size() < 4) {
            response = RESPParser::error_string("Wrong number of arguments for the command");
        } else {
            int idx = 1;
            double block_ms = -1;
            if (request_array[idx] == "block") {
                block_ms = std::stod(request_array[idx + 1]);
                idx += 2;
            }
            if (request_array[idx] != "streams") {
                response = RESPParser::error_string("Invalid arguments for the command");
            } else {
                idx++;
                int size = (request_array.size() - idx) / 2;
                LOG_INFO("idx: ", std::to_string(idx), " size: ", std::to_string(size));
                std::vector<std::string> keys(request_array.begin() + idx,
                                              request_array.begin() + idx + size);
                std::vector<std::string> ids(request_array.begin() + idx + size,
                                             request_array.end());

                LOG_INFO("keys: ", std::to_string(keys.size()),
                         " ids: ", std::to_string(ids.size()));
                try {
                    std::optional<std::string> result = redisStore.xread(keys, ids);
                    if (result.has_value()) {
                        response = result.value();
                    } else {
                        if (block_ms >= 0) {
                            for (int i = 0; i < keys.size(); i++) {
                                LOG_INFO("Client: ", client_fd, " key: ", keys[i],
                                         " is added to blocked");
                                auto id = redisStore.parse_xread_id(keys[i], ids[i]);
                                client_state[client_fd] = {client_fd,
                                                           keys[i],
                                                           id,
                                                           block_ms / 1000,
                                                           std::chrono::steady_clock::now(),
                                                           BlockType::XREAD};
                                blocked_clients[keys[i]].push_back(client_fd);
                                return "";
                            }
                        }
                    }
                } catch (std::exception& e) {
                    LOG_ERROR("XREAD error: ", e.what());
                    response = RESPParser::error_string(e.what());
                }
            }
        }
    } else if (request_array[0] == "INCR") {
        if (request_array.size() != 2) {
            response = RESPParser::error_string("Wrong number of arguments for command");
        } else {
            auto [valid, resp] = redisStore.incr(request_array[1]);
            if (!valid) {
                response = RESPParser::error_string("value is not an integer or out of range");
            } else {
                response = RESPParser::number(resp);
            }
        }
    } else if (request_array[0] == "MULTI") {
        if (request_array.size() != 1) {
            response = RESPParser::error_string("Wrong number of arguments for command");
        } else {
            ClientState state = {client_fd,       "",   {}, 0, std::chrono::steady_clock::now(),
                                 BlockType::NONE, true, {}};
            client_state[client_fd] = state;
            response = RESPParser::simple_string("OK");
        }
    } else if (request_array[0] == "EXEC") {
        std::vector<std::string> responses;
        ClientState& state = client_state[client_fd];
        if (state.multi) {

            response = "*" + std::to_string(state.commands.size()) + "\r\n";
            for (const auto cmd : state.commands) {
                response += execute_command(client_fd, cmd);
            }
            LOG_INFO("EXEC repsonse: ", response);
        } else {
            response = RESPParser::error_string("EXEC without MULTI");
        }
        client_state.erase(client_fd);
    } else if (request_array[0] == "DISCARD") {
        ClientState& state = client_state[client_fd];
        if (state.multi) {
            response = RESPParser::simple_string("OK");
        } else {
            response = RESPParser::error_string("DISCARD without MULTI");
        }
        client_state.erase(client_fd);
    } else if (request_array[0] == "REPLCONF") {
        if (request_array[1] == "GETACK" || request_array[1] == "getack") {
            response = RESPParser::array({"REPLCONF", "ACK", std::to_string(master_repl_offset)});
            LOG_INFO("[Slave]: REPLCONF ACK ", std::to_string(master_repl_offset));
        } else {
            response = RESPParser::simple_string("OK");
        }
        LOG_INFO("REPLConf: ", response);
    } else if (request_array[0] == "WAIT") {
        if (request_array.size() != 3) {
            response = RESPParser::error_string("Wrong number of arguments for the command");
        } else {
            int num_replicas = std::stoi(request_array[1]);
            double block_ms = std::stod(request_array[2]);
            if (num_replicas == 0) {
                response = ":0\r\n";
            } else {

                ClientState state = {client_fd,
                                     "",
                                     {0, 0},
                                     block_ms / 1000,
                                     std::chrono::steady_clock::now(),
                                     BlockType::WAIT,
                                     false,
                                     {},
                                     num_replicas,
                                     master_repl_offset};
                int acks = 0;
                for (auto& [sfd, slave] : slave_fds) {
                    LOG_INFO("repl_offset: ", std::to_string(slave.repl_offset),
                             " target: ", std::to_string(state.wait_target_offset),
                             " timeout: ", request_array[2]);
                    if (slave.repl_offset >= state.wait_target_offset)
                        ++acks;
                }
                if (acks >= state.num_replicas || acks == slave_fds.size()) {
                    response = RESPParser::number(acks);
                    LOG_INFO("WAIT finished for client ", client_fd, ": acks=", acks);
                } else {
                    client_state[client_fd] = state;
                    for (auto& [fd, slave] : slave_fds) {
                        std::string cmd = "*3\r\n$8\r\nREPLCONF\r\n$6\r\nGETACK\r\n$1\r\n*\r\n";
                        send(fd, cmd.c_str(), cmd.size(), 0);
                    }
                    LOG_INFO("[Master]: Sent GETACK");
                }
            }
        }
    } else if (request_array[0] == "CONFIG") {
        if (request_array.size() < 3) {
            response = RESPParser::error_string("Wrong number of arguments for the command");
        } else {
            if (request_array[1] == "GET") {
                if (request_array[2] == "dir") {
                    response = RESPParser::array({"dir", persist.getDir()});
                } else if (request_array[2] == "dbfilename") {
                    response = RESPParser::array({"dbfilename", persist.getDbFileName()});
                }
            }
        }
    } else if (request_array[0] == "KEYS") {
        if (request_array.size() != 2) {
            response = RESPParser::error_string("Wrong number of arguments for the command");
        } else {
            std::vector<std::string> resp;
            resp = redisStore.keys("*");
            LOG_INFO("KEYS: Size of resp: ", std::to_string(resp.size()));
            response = RESPParser::array(resp);
        }
    } else if (request_array[0] == "SUBSCRIBE") {
        if (request_array.size() != 2) {
            response = RESPParser::error_string("Wrong number of arguments for the commands");
        } else {
            const std::string& channel = request_array[1];
            int val = pubSub.subscribe(client_fd, channel);
            if (val != -1) {
                ClientState state = {client_fd,
                                     "",
                                     {},
                                     0,
                                     std::chrono::steady_clock::now(),
                                     BlockType::NONE,
                                     false,
                                     {},
                                     0,
                                     0,
                                     true};
                client_state[client_fd] = state;
                response = RESPParser::subscribe(std::make_tuple("subscribe", channel, val));
            } else {
                response = RESPParser::error_string("Some error occured in SUBSCRIBE");
            }
        }
    } else if (request_array[0] == "PUBLISH") {
        if (request_array.size() != 3) {
            response = RESPParser::error_string("Wrong number of arguments for command");
        } else {
            int val = pubSub.publish(request_array[1], request_array[2]);
            if (val != -1) {
                response = RESPParser::number(val);
            } else {
                response = RESPParser::error_string("Error occured in PUBLISH");
            }
        }
    } else if (request_array[0] == "ZADD") {
        if (request_array.size() != 4) {
            response = RESPParser::error_string("Wrong number of arguments for command");
        } else {
            int add =
                redisStore.zadd(request_array[1], std::stod(request_array[2]), request_array[3]);
            if (add != -1) {
                response = RESPParser::number(add);
            } else {
                response = RESPParser::error_string("Some error occured in ZADD");
            }
        }
    } else if (request_array[0] == "ZRANK") {
        if (request_array.size() != 3) {
            response = RESPParser::error_string("Wrong number of arguments for command");
        } else {
            int rank = redisStore.zrank(request_array[1], request_array[2]);
            if (rank != -1) {
                response = RESPParser::number(rank);
            } else {
                response = RESPParser::null_string();
            }
        }
    } else if (request_array[0] == "ZRANGE") {
        if (request_array.size() != 4) {
            response = RESPParser::error_string("Wrong number of arguments for command");
        } else {
            std::vector<std::string> range = redisStore.zrange(
                request_array[1], std::stoi(request_array[2]), std::stoi(request_array[3]));
            response = RESPParser::array(range);
        }
    } else if (request_array[0] == "ZCARD") {
        if (request_array.size() != 2) {
            response = RESPParser::error_string("Wrong number of arguments for command");
        } else {
            int card = redisStore.zcard(request_array[1]);
            if (card != -1) {
                response = RESPParser::number(card);
            } else {
                response = RESPParser::error_string("Some error occured in ZCARD");
            }
        }
    } else if (request_array[0] == "ZSCORE") {
        if (request_array.size() != 3) {
            response = RESPParser::error_string("Wrong number of arguments for command");
        } else {
            double score = redisStore.zscore(request_array[1], request_array[2]);
            std::ostringstream oss;
            oss << std::fixed << std::setprecision(17) << score;
            response = RESPParser::bulk_string(oss.str());
        }
    } else if (request_array[0] == "ZREM") {
        if (request_array.size() != 3) {
            response = RESPParser::error_string("Wrong number of arguments for command");
        } else {
            int rem = redisStore.zrem(request_array[1], request_array[2]);
            if (rem != -1) {
                response = RESPParser::number(rem);
            } else {
                response = RESPParser::error_string("Some error occured in ZREM");
            }
        }
    } else if (request_array[0] == "GEOADD") {
        if (request_array.size() != 5) {
            response = RESPParser::error_string("Wrong number of arguments for command");
        } else {
            int val = redisStore.geoadd(request_array[1], std::stod(request_array[2]),
                                        std::stod(request_array[3]), request_array[4]);
            if (val >= 0) {
                response = RESPParser::number(val);
            } else if (val == -1) {
                response = RESPParser::error_string("Some error occured in GEOADD");
            } else {
                response = RESPParser::error_string("ERR invalid longitude,latitude pair " +
                                                    request_array[2] + "," + request_array[3]);
            }
        }
    } else if (request_array[0] == "GEOPOS") {
        if (request_array.size() < 3) {
            response = RESPParser::error_string("Wrong number of arguments for command");
        } else {
            std::vector<std::pair<double, double>> coords = redisStore.geopos(
                request_array[1], std::vector(request_array.begin() + 2, request_array.end()));
            response = RESPParser::geopos(coords);
        }
    } else if (request_array[0] == "GEODIST") {
        if (request_array.size() != 4) {
            response = RESPParser::error_string("Wrong number of arguments for command");
        } else {
            double dist = redisStore.geodist(request_array[1], request_array[2], request_array[3]);
            response = RESPParser::bulk_string(std::to_string(dist));
        }
    } else if (request_array[0] == "GEOSEARCH") {
        if (request_array.size() != 8) {
            response = RESPParser::error_string("Wrong number of arguments for command");
        } else {
            std::string unit = request_array[7];
            double factor = 1;
            if (unit == "km") {
                factor = 1000;
            } else if (unit == "mi") {
                factor = 1609.34;
            } else if (unit == "ft") {
                factor = 0.3048;
            }
            std::vector<std::string> places = redisStore.geosearch(
                request_array[1], std::stod(request_array[3]), std::stod(request_array[4]),
                std::stod(request_array[6]) * factor);
            response = RESPParser::array(places);
        }
    } else if (request_array[0] == "ACL") {
        if (request_array.size() < 2) {
            response = RESPParser::error_string("Wrong number of arguments for command");
        } else {
            if (request_array[1] == "GETUSER") {
                response = "*4\r\n$5\r\nflags\r\n";
                if (user_auth_details[default_user].flags & flag_value.at("nopass"))
                    response += "*1\r\n$6\r\nnopass\r\n";
                else
                    response += "*0\r\n";
                response += "$9\r\npasswords\r\n";
                if (user_auth_details[default_user].hashed_password.empty())
                    response = "*0\r\n";
                else
                    response = "*1\r\n" + RESPParser::bulk_string(
                                              user_auth_details[default_user].hashed_password);

            } else if (request_array[1] == "SETUSER") {
                const std::string& user = request_array[2];
                const std::string& password = request_array[3];
                AuthDetails details = user_auth_details[user];
                details.flags &= ~flag_value.at("nopass");
                details.hashed_password = sha256(password.substr(1));
                user_auth_details[user] = details;
                LOG_INFO("User: ", user, " hashed_password: ", details.hashed_password);
            } else {
                if (client_auth[client_fd].empty()) {
                    response = RESPParser::error_string("NOAUTH Authentication required.");
                } else {
                    response = RESPParser::bulk_string(client_auth[client_fd]);
                }
            }
        }
    } else if (request_array[0] == "AUTH") {
        if (request_array.size() != 3) {
            response = RESPParser::error_string("Wrong number of arguments for command");
        } else {
            const std::string& user = request_array[2];
            const std::string& password = request_array[3];
            AuthDetails details = user_auth_details[user];
            if (details.hashed_password == sha256(password)) {
                client_auth[client_fd] = user;
                response = RESPParser::simple_string("OK");
            } else {
                response = RESPParser::error_string(
                    "WRONGPASS invalid username-password pair or user is disabled.");
            }
        }
    } else {
        response = "-ERR unknown command\r\n";
    }

    return response;
}

std::string RedisServer::execute_command_sub_mode(int client_fd,
                                                  std::vector<std::string> request_array) {
    std::string response;
    if (request_array[0] == "PING") {
        response = RESPParser::array({"pong", ""});
        LOG_INFO("respone ", response);
    } else if (request_array[0] == "SUBSCRIBE") {
        if (request_array.size() != 2) {
            response = RESPParser::error_string("Wrong number of arguments for the commands");
        } else {
            const std::string& channel = request_array[1];
            int val = pubSub.subscribe(client_fd, channel);
            if (val != -1) {
                ClientState state = {client_fd,
                                     "",
                                     {},
                                     0,
                                     std::chrono::steady_clock::now(),
                                     BlockType::NONE,
                                     false,
                                     {},
                                     0,
                                     0,
                                     true};
                client_state[client_fd] = state;
                response = RESPParser::subscribe(std::make_tuple("subscribe", channel, val));
            } else {
                response = RESPParser::error_string("Some error occured in SUBSCRIBE");
            }
        }
    } else if (request_array[0] == "UNSUBSCRIBE") {
        if (request_array.size() != 2) {
            response = RESPParser::error_string("Wrong number of arguments for command");
        } else {
            int val = pubSub.unsubscribe(client_fd, request_array[1]);
            if (val != -1) {
                response =
                    RESPParser::subscribe(std::make_tuple("unsubscribe", request_array[1], val));
            } else {
                response = RESPParser::error_string("Error occured in UNSUBSCRIBE");
            }
        }
    } else {
        response =
            RESPParser::error_string("Can't execute '" + request_array[0] + "' in subscribed mode");
    }

    return response;
}

void RedisServer::check_blocked_clients_timeout() {
    auto now = std::chrono::steady_clock::now();
    std::vector<int> to_unblock;

    for (auto& [fd, state] : client_state) {
        double elapsed = std::chrono::duration<double>(now - state.start).count();
        if (state.key != "" && state.timeout > 0) {
            if (elapsed >= state.timeout) {
                to_unblock.push_back(fd);
            }
        } else if (state.block_type == BlockType::WAIT) {
            LOG_DEBUG("Checking blocked client: ", fd, " key: ", state.key,
                      " timeout: ", state.timeout,
                      " block: ", std::to_string(state.block_type == BlockType::WAIT));
            int acks = 0;
            for (auto& [sfd, slave] : slave_fds) {
                LOG_INFO("repl_offset: ", std::to_string(slave.repl_offset),
                         " target: ", std::to_string(state.wait_target_offset));
                if (slave.repl_offset >= state.wait_target_offset)
                    ++acks;
            }
            if (acks >= state.num_replicas || elapsed >= state.timeout) {
                std::string response = ":" + std::to_string(acks) + "\r\n";
                send(fd, response.c_str(), response.size(), 0);
                LOG_INFO("WAIT finished for client ", fd, ": acks=", acks);
                to_unblock.push_back(fd);
            }
        }
    }

    if (!to_unblock.empty()) {
        for (int fd : to_unblock) {
            auto& state = client_state[fd];
            std::string response = RESPParser::null_array();
            if (state.block_type != BlockType::WAIT) {
                send(fd, response.c_str(), response.size(), 0);
            }
            blocked_clients[state.key].erase(std::remove(blocked_clients[state.key].begin(),
                                                         blocked_clients[state.key].end(), fd));
            if (blocked_clients[state.key].empty()) {
                blocked_clients.erase(state.key);
            }
            LOG_INFO("Blocked client: ", fd, " expired key: ", state.key);
            client_state.erase(fd);
        }
    }
}

void RedisServer::check_blocked_clients(int client_fd, const std::string& key) {
    if (blocked_clients.find(key) == blocked_clients.end())
        return;

    auto it = blocked_clients.find(key);
    auto& dq = it->second;
    auto front = dq.front();
    dq.pop_front();
    ClientState state = client_state[front];
    std::string wait_response;
    bool success = false;
    if (BlockType::XREAD == state.block_type) {
        if (auto val = redisStore.xread({state.key}, {std::to_string(state.id.first) + "-" +
                                                      std::to_string(state.id.second)})) {
            LOG_INFO("XREAD woke client: ", state.client_fd, " key: ", key,
                     " value: ", val.value());
            send(state.client_fd, val.value().c_str(), val.value().size(), 0);
            success = true;
        }
    } else {
        if (auto val = redisStore.lpop(key, 1)) {
            LOG_INFO("BLPOP woke client: ", state.client_fd, " key: ", key,
                     " value: ", val.value()[0]);
            wait_response = RESPParser::array({key, val.value()[0]});
            send(state.client_fd, wait_response.c_str(), wait_response.size(), 0);
            success = true;
        }
    }
    if (success) {
        client_state.erase(state.client_fd);

        if (it->second.empty()) {
            blocked_clients.erase(it);
        }

        LOG_DEBUG("Size of key: ", key, " size: ", dq.size());
    }
}

bool RedisServer::is_write_command(const std::string& cmd) {
    static std::unordered_set<std::string> write_cmd = {"SET",  "RPUSH", "LPUSH",
                                                        "XADD", "INCR",  "ZADD"};
    return write_cmd.count(cmd) > 0;
}