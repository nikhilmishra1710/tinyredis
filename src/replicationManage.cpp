#include "include/logger_macro.hpp"
#include "include/replicationManager.hpp"
#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <string>
#include <sys/socket.h>
#include <unistd.h>

bool ReplicationManager::connectToMaster(const std::string& host, int port) {
    master.host = host;
    master.port = port;

    struct sockaddr_in master_addr{};
    master_addr.sin_family = AF_INET;
    master_addr.sin_port = htons(port);
    inet_pton(AF_INET, host.c_str(), &master_addr.sin_addr);

    master.fd = socket(AF_INET, SOCK_STREAM, 0);
    if (master.fd < 0) {
        LOG_ERROR("Failed to create master socket");
        return false;
    }

    if (connect(master.fd, (struct sockaddr*) &master_addr, sizeof(master_addr)) < 0) {
        LOG_ERROR("Failed to connect to master: ", std::to_string(errno));
        close(master.fd);
        master.fd = -1;
        return false;
    }

    LOG_INFO("Connected to master: ", host, ":", std::to_string(port));
    fcntl(master.fd, F_SETFL, O_NONBLOCK);
    master.state = ReplState::WAIT_PONG;
    sendCommand("*1\r\n$4\r\nPING\r\n");
    return true;
}

bool ReplicationManager::sendCommand(const std::string& cmd) {
    if (master.fd < 0)
        return false;
    ssize_t n = send(master.fd, cmd.c_str(), cmd.size(), 0);
    if (n < 0) {
        LOG_ERROR("Failed to send command: ", std::to_string(errno));
        return false;
    }
    LOG_DEBUG("[Replication]: Sent command: ", cmd.substr(0, cmd.size() - 2));
    return true;
}

bool ReplicationManager::readFromMaster() {
    char buf[1024];
    ssize_t n = recv(master.fd, buf, sizeof(buf) - 1, 0);
    if (n <= 0)
        return false;
    buf[n] = '\0';
    master.recv_buffer.append(buf);
    // process full RESP replies terminated with CRLF
    size_t pos;
    while ((pos = master.recv_buffer.find("\r\n")) != std::string::npos) {
        std::string line = master.recv_buffer.substr(0, pos);
        master.recv_buffer.erase(0, pos + 2);
        advanceHandshake(line);
    }
    return true;
}

void ReplicationManager::advanceHandshake(const std::string& reply) {
    LOG_INFO("Master replied: ", reply);

    switch (master.state) {
    case ReplState::WAIT_PONG:
        if (reply == "+PONG") {
            sendCommand("*3\r\n$8\r\nREPLCONF\r\n$14\r\nlistening-port\r\n$" +
                        std::to_string(std::to_string(port).size()) + "\r\n" +
                        std::to_string(port) + "\r\n");
            master.state = ReplState::WAIT_REPLCONF_ACK;
        }
        break;

    case ReplState::WAIT_REPLCONF_ACK:
        if (reply == "+OK") {
            sendCommand("*3\r\n$8\r\nREPLCONF\r\n$4\r\ncapa\r\n$6\r\npsync2\r\n");
            master.state = ReplState::WAIT_REPLCONF_CAPA_ACK;
        }
        break;

    case ReplState::WAIT_REPLCONF_CAPA_ACK:
        if (reply == "+OK") {
            sendCommand("*3\r\n$5\r\nPSYNC\r\n$1\r\n?\r\n$2\r\n-1\r\n");
            master.state = ReplState::WAIT_PSYNC_ACK;
        }
        break;

    case ReplState::WAIT_PSYNC_ACK:
        if (reply.find("+FULLRESYNC") == 0) {
            LOG_INFO("Full resync started: ", reply);
            master.state = ReplState::SYNCED;
            // You could read mock data now
        }
        break;

    case ReplState::SYNCED:
        if (reply.find("$") == 0) { // fake snapshot data
            LOG_INFO("Received snapshot: ", reply);
            master.state = ReplState::CONNECTED;
            LOG_INFO("Replication handshake complete!");
        }
        break;

    default:
        break;
    }
}

void ReplicationManager::handleMasterIO() {
    if (master.fd < 0)
        return;
    readFromMaster();
}

void ReplicationManager::closeConnection() {
    if (master.fd >= 0)
        close(master.fd);
    master.fd = -1;
    master.state = ReplState::DISCONNECTED;
}
