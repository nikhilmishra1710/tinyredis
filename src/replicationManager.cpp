#include "include/replicationManager.hpp"
#include "include/logger_macro.hpp"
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
    char buf[5136];
    ssize_t n = recv(master.fd, buf, sizeof(buf) - 1, 0);
    if (n == 0) {
        // Peer has performed an orderly shutdown
        LOG_WARN("Master closed the connection (recv returned 0)");
        return false;
    }
    if (n < 0) {
        if (errno == EAGAIN || errno == EWOULDBLOCK) {
            // No data available on non-blocking socket
            LOG_DEBUG("No data available yet on master socket (EAGAIN/EWOULDBLOCK)");
            return true; // not a fatal error, just no data this cycle
        } else if (errno == EINTR) {
            // Interrupted by signal
            LOG_DEBUG("recv() interrupted by signal, retrying...");
            return true;
        } else {
            LOG_ERROR("recv() failed: errno=", errno, " (", errno, ")");
            return false;
        }
    }
    buf[n] = '\0';
    master.recv_buffer.append(buf);
    LOG_INFO("[Slave] buffer: ", master.recv_buffer);
    if (master.state < ReplState::CONNECTED)
        advanceHandshake(master.recv_buffer);
    if (onCommand)
        onCommand(master.recv_buffer);

    master.recv_buffer.clear();
    return true;
}

void ReplicationManager::advanceHandshake(const std::string& reply) {
    LOG_INFO("Master replied: ", reply);

    switch (master.state) {
    case ReplState::WAIT_PONG:
        if (reply == "+PONG\r\n") {
            sendCommand("*3\r\n$8\r\nREPLCONF\r\n$14\r\nlistening-port\r\n$" +
                        std::to_string(std::to_string(port).size()) + "\r\n" +
                        std::to_string(port) + "\r\n");
            master.state = ReplState::WAIT_REPLCONF_ACK;
        }
        break;

    case ReplState::WAIT_REPLCONF_ACK:
        if (reply == "+OK\r\n") {
            sendCommand("*3\r\n$8\r\nREPLCONF\r\n$4\r\ncapa\r\n$6\r\npsync2\r\n");
            master.state = ReplState::WAIT_REPLCONF_CAPA_ACK;
        }
        break;

    case ReplState::WAIT_REPLCONF_CAPA_ACK:
        if (reply == "+OK\r\n") {
            sendCommand("*3\r\n$5\r\nPSYNC\r\n$1\r\n?\r\n$2\r\n-1\r\n");
            master.state = ReplState::WAIT_PSYNC_ACK;
        }
        break;

    case ReplState::WAIT_PSYNC_ACK:
        if (reply.find("+FULLRESYNC") == 0) {
            LOG_INFO("Full resync started: ", reply);
            master.state = ReplState::SYNCED;
            if (reply.find("$") != std::string::npos) { // fake snapshot data
                master.state = ReplState::CONNECTED;
                LOG_INFO("Replication handshake complete!");
            }
        }
        break;

    case ReplState::SYNCED:
        if (reply.find("$") != std::string::npos) { // fake snapshot data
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
    while (readFromMaster())
        ;
}

void ReplicationManager::closeConnection() {
    if (master.fd >= 0)
        close(master.fd);
    master.fd = -1;
    master.state = ReplState::DISCONNECTED;
}
