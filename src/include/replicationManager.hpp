#ifndef REPL_MANAGER_H
#define REPL_MANAGER_H

#include <string>

enum class ReplState {
    DISCONNECTED,
    CONNECTING,
    WAIT_CONNECT,
    SEND_PING,
    WAIT_PONG,
    SEND_REPLCONF,
    WAIT_REPLCONF_ACK,
    SEND_PSYNC,
    WAIT_PSYNC_ACK,
    SYNCED
};

struct MasterConn {
    int fd = -1;
    ReplState state = ReplState::DISCONNECTED;
    std::string recv_buf;
    std::string host;
    int port = 0;
};

class ReplicationManager {
public:
    bool connectToMaster(const std::string& host, int port);
    void handleReadableFd();
    void sendData();
    void closeConnection();

    bool isConnected();

    int getFd() const { return master.fd; }
    ReplState getState() const { return master.state; }

private:
    MasterConn master;
    void processIncomingData();
    void advanceState(const std::string& response);
};

#endif