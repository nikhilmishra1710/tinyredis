#include <arpa/inet.h>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <netdb.h>
#include <string>
#include <sys/socket.h>
#include <sys/types.h>
#include <thread>
#include <unistd.h>
#include <vector>

int main() {
  // Flush after every std::cout / std::cerr
  std::cout << std::unitbuf;
  std::cerr << std::unitbuf;

  const char *server_ip = "127.0.0.1"; // localhost
  int server_port = 6379;

  int sock_fd = socket(AF_INET, SOCK_STREAM, 0);
  if (sock_fd < 0) {
    std::cerr << "Failed to create socket\n";
    return 1;
  }

  struct sockaddr_in server_addr{};
  server_addr.sin_family = AF_INET;
  server_addr.sin_port = htons(server_port);
  if (inet_pton(AF_INET, server_ip, &server_addr.sin_addr) <= 0) {
    std::cerr << "Invalid server IP\n";
    return 1;
  }

  if (connect(sock_fd, (struct sockaddr *)&server_addr, sizeof(server_addr)) <
      0) {
    std::cerr << "Failed to connect to server\n";
    return 1;
  }

  std::cout << "Connected to server at " << server_ip << ":" << server_port
            << "\n";

  // Optional: send some data if needed
  // std::string message = "PING\r\n";
  // send(sock_fd, message.c_str(), message.size(), 0);

  // Read response
  std::vector<std::string> request = {
      "*1\r\n$4\r\nPING\r\n",
      "*1\r\n$4\r\nPING\r\n",
      "*2\r\n$4\r\nECHO\r\n$4\r\nhey\r\n",
      "*3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$3\r\nbar\r\n",
      "*2\r\n$3\r\nGET\r\n$3\r\nfoo\r\n",
      "*5\r\n$3\r\nSET\r\n$3\r\nfo1\r\n$3\r\nbar\r\n$2\r\nEX\r\n$1\r\n2\r\n",
      "*2\r\n$3\r\nGET\r\n$3\r\nfo1\r\n",
      "*2\r\n$3\r\nGET\r\n$3\r\nfo1\r\n",
      "*3\r\n$5\r\nRPUSH\r\n$8\r\nlist_key\r\n$4\r\nfoo1\r\n",
      "*5\r\n$5\r\nRPUSH\r\n$8\r\nlist_key\r\n$4\r\nfoo2\r\n$4\r\nfoo3\r\n$4\r\nfoo4\r\n",
      "*4\r\n$6\r\nLRANGE\r\n$8\r\nlist_key\r\n$1\r\n0\r\n$1\r\n2",
      "*4\r\n$6\r\nLRANGE\r\n$8\r\nlist_key\r\n$1\r\n4\r\n$1\r\n2",
      "*4\r\n$6\r\nLRANGE\r\n$8\r\nlist_key\r\n$1\r\n0\r\n$2\r\n10",
      "*4\r\n$6\r\nLRANGE\r\n$8\r\nlist_key\r\n$2\r\n-9\r\n$2\r\n-1",
      "*5\r\n$5\r\nLPUSH\r\n$9\r\nlist_key2\r\n$4\r\nfoo2\r\n$4\r\nfoo3\r\n$4\r\nfoo4\r\n",
      "*4\r\n$6\r\nLRANGE\r\n$9\r\nlist_key2\r\n$2\r\n-9\r\n$2\r\n-1",
      "*2\r\n$4\r\nLLEN\r\n$9\r\nlist_key2\r\n",
      "*2\r\n$4\r\nLLEN\r\n$9\r\nlist_key3\r\n",
      "*3\r\n$4\r\nLPOP\r\n$9\r\nlist_key2\r\n$1\r\n2\r\n",
      "*2\r\n$4\r\nLPOP\r\n$9\r\nlist_key3\r\n"

  };
  for (int i = 0; i < request.size(); i++) {
    send(sock_fd, request[i].c_str(), request[i].size(), 0);
    char buffer[1024] = {0};
    int bytes_received = recv(sock_fd, buffer, sizeof(buffer) - 1, 0);
    if (bytes_received > 0) {
      buffer[bytes_received] = '\0';
      std::cout << "Received from server: " << buffer;
    } else {
      std::cerr << "No response from server\n";
    }
    if (i==6) {
      std::this_thread::sleep_for(std::chrono::seconds(2));
    }

  }

  close(sock_fd);
  return 0;
}
