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
    master.state = ReplState::WAIT_CONNECT;
    return true;
}

void ReplicationManager::sendData() {
    if (master.fd < 0)
        return;

    if (master.state == ReplState::WAIT_CONNECT) {
        int err = 0;
        socklen_t len = sizeof(err);
        getsockopt(master.fd, SOL_SOCKET, SO_ERROR, &err, &len);

        if (err == 0) {
            std::cout << "[Replication] Master connected!\n";
            master.state = ReplState::SEND_PING;
            std::string ping = "*1\r\n$4\r\nPING\r\n";
            send(master.fd, ping.c_str(), ping.size(), 0);
            master.state = ReplState::WAIT_PONG;
        } else {
            LOG_ERROR("[Replication] Connect failed: ", std::to_string(err));
            closeConnection();
        }
    }
}

void ReplicationManager::handleReadableFd() {
    if (master.fd < 0)
        return;

    char buf[1024];
    int n = recv(master.fd, buf, sizeof(buf) - 1, 0);
    if (n <= 0) {
        LOG_ERROR("[Replication] Master disconnected", std::to_string(master.fd));
        closeConnection();
        return;
    }

    buf[n] = '\0';
    master.recv_buf += buf;
    processIncomingData();
}

void ReplicationManager::processIncomingData() {
    if (master.state == ReplState::WAIT_PONG &&
        master.recv_buf.find("+PONG") != std::string::npos) {
        LOG_INFO("[Replication] Got PONG, sending REPLCONF");
        // std::string replconf = "*3\r\n$8\r\nREPLCONF\r\n$14\r\nlistening-port\r\n$4\r\n6380\r\n";
        // send(master.fd, replconf.c_str(), replconf.size(), 0);
        master.state = ReplState::WAIT_REPLCONF_ACK;
        master.recv_buf.clear();
    } else if (master.state == ReplState::WAIT_REPLCONF_ACK &&
               master.recv_buf.find("+OK") != std::string::npos) {
        LOG_INFO("[Replication] Got REPLCONF ACK, sending PSYNC");
        std::string psync = "*3\r\n$5\r\nPSYNC\r\n$1\r\n?\r\n$2\r\n-1\r\n";
        send(master.fd, psync.c_str(), psync.size(), 0);
        master.state = ReplState::WAIT_PSYNC_ACK;
        master.recv_buf.clear();
    } else if (master.state == ReplState::WAIT_PSYNC_ACK &&
               master.recv_buf.find("+FULLRESYNC") != std::string::npos) {
        LOG_INFO("[Replication] PSYNC successful — replication synced!");
        master.state = ReplState::SYNCED;
        master.recv_buf.clear();
    }
}

void ReplicationManager::closeConnection() {
    if (master.fd >= 0)
        close(master.fd);
    master.fd = -1;
    master.state = ReplState::DISCONNECTED;
}

bool ReplicationManager::isConnected() {
    return master.fd >= 0 && master.state == ReplState::SYNCED;
}
