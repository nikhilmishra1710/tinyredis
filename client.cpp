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

int main(int argc, char* argv[]) {
    // Flush after every std::cout / std::cerr
    if (argc != 2) {
        std::cerr << "Check argc" << std::endl;
    }
    std::cout << std::unitbuf;
    std::cerr << std::unitbuf;

    const char* server_ip = "127.0.0.1"; // localhost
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

    if (connect(sock_fd, (struct sockaddr*) &server_addr, sizeof(server_addr)) < 0) {
        std::cerr << "Failed to connect to server\n";
        return 1;
    }

    std::cout << "Connected to server at " << server_ip << ":" << server_port << "\n";

    // Optional: send some data if needed
    // std::string message = "PING\r\n";
    // send(sock_fd, message.c_str(), message.size(), 0);
    // BLPOP
    //"*3\r\n$5\r\nBLPOP\r\n$5\r\nlist1\r\n$3\r\n5.5\r\n"
    // Read response
    // "*3\r\n$3\r\nSET\r\n$5\r\nlist1\r\n$3\r\n5.5\r\n",
    // "*2\r\n$4\r\nTYPE\r\n$5\r\nlist1\r\n",
    // "*5\r\n$4\r\nXADD\r\n$4\r\nskey\r\n$3\r\n1-*\r\n$3\r\nfo1\r\n$3\r\nbar",
    // "*5\r\n$4\r\nXADD\r\n$4\r\nskey\r\n$3\r\n1-*\r\n$3\r\nfo2\r\n$3\r\nbar",
    // "*7\r\n$4\r\nXADD\r\n$4\r\nskey\r\n$3\r\n2-*\r\n$3\r\nfo4\r\n$3\r\nbar\r\n$3\r\nfo5\r\n$3\r\nbar",
    // "*5\r\n$4\r\nXADD\r\n$4\r\nskey\r\n$3\r\n3-*\r\n$3\r\nfo6\r\n$3\r\nbar",
    // "*5\r\n$4\r\nXADD\r\n$4\r\nskey\r\n$1\r\n*\r\n$3\r\nfo3\r\n$3\r\nbar",
    // "*2\r\n$4\r\nTYPE\r\n$4\r\nskey\r\n",
    // "*4\r\n$6\r\nXRANGE\r\n$4\r\nskey\r\n$1\r\n1\r\n$1\r\n2",
    // "*4\r\n$6\r\nXRANGE\r\n$4\r\nskey\r\n$1\r\n-\r\n$1\r\n2",
    // "*4\r\n$6\r\nXRANGE\r\n$4\r\nskey\r\n$1\r\n1\r\n$1\r\n+",
    // "*4\r\n$6\r\nXRANGE\r\n$4\r\nskey\r\n$1\r\n-\r\n$1\r\n+",
    // "*4\r\n$5\r\nXREAD\r\n$7\r\nstreams\r\n$4\r\nskey\r\n$3\r\n0-0",
    // "*6\r\n$5\r\nXREAD\r\n$5\r\nblock\r\n$5\r\n10000\r\n$7\r\nstreams\r\n$4\r\nbkey\r\n$3\r\n9-0"
    //
    // "*2\r\n$4\r\nINFO\r\n$11\r\nreplication\r\n",
    // "*3\r\n$3\r\nSET\r\n$5\r\nlist1\r\n$3\r\n5.5\r\n",
    // "*3\r\n$4\r\nWAIT\r\n$1\r\n1\r\n$6\r\n100000"
    //
    // "*3\r\n$6\r\nCONFIG\r\n$3\r\nGET\r\n$3\r\ndir\r\n",
    // "*3\r\n$6\r\nCONFIG\r\n$3\r\nGET\r\n$10\r\ndbfilename\r\n"
    std::vector<std::string> request = {
        "*4\r\n$4\r\nZADD\r\n$3\r\nkey\r\n$3\r\n1.1\r\n$3\r\nfoo\r\n",
        "*3\r\n$6\r\nZSCORE\r\n$3\r\nkey\r\n$3\r\nfoo\r\n",
        "*4\r\n$4\r\nZADD\r\n$3\r\nkey\r\n$3\r\n1.9\r\n$3\r\nbar\r\n",
        "*4\r\n$4\r\nZADD\r\n$3\r\nkey\r\n$3\r\n1.9\r\n$3\r\nbaz\r\n",
        "*4\r\n$4\r\nZADD\r\n$3\r\nkey\r\n$3\r\n2.9\r\n$3\r\nbat\r\n",
        "*3\r\n$6\r\nZSCORE\r\n$3\r\nkey\r\n$3\r\nfoo\r\n",
        "*4\r\n$6\r\nZRANGE\r\n$3\r\nkey\r\n$1\r\n0\r\n$2\r\n-1\r\n",
        "*1\r\n$4\r\nPING\r\n"};
    for (int i = 0; i < request.size(); i++) {
        send(sock_fd, request[i].c_str(), request[i].size(), 0);
        char buffer[1024] = {0};
        int bytes_received = recv(sock_fd, buffer, sizeof(buffer) - 1, 0);
        if (bytes_received > 0) {
            buffer[bytes_received] = '\0';
            std::cout << "[" << argv[1] << "]-[" << i << "]"
                      << "Received from server: " << buffer;
        } else {
            std::cerr << "No response from server\n";
        }
        if (i == 6) {
            std::this_thread::sleep_for(std::chrono::seconds(2));
        }
    }

    close(sock_fd);
    return 0;
}
