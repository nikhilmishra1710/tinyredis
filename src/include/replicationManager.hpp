#ifndef REPL_MANAGER_H
#define REPL_MANAGER_H

#include <functional>
#include <string>

enum ReplState {
    DISCONNECTED,
    CONNECTING,
    WAIT_CONNECT,
    SEND_PING,
    WAIT_PONG,
    SEND_REPLCONF,
    WAIT_REPLCONF_ACK,
    WAIT_REPLCONF_CAPA_ACK,
    SEND_PSYNC,
    WAIT_PSYNC_ACK,
    SYNCED,
    CONNECTED
};

struct MasterConn {
    int fd = -1;
    ReplState state = ReplState::DISCONNECTED;
    std::string recv_buffer;
    std::string host;
    int port = 0;
};

class ReplicationManager {
  public:
    using CommandCallback = std::function<void(std::string&)>;

    ReplicationManager(int port_) : port(port_) {
    }
    bool connectToMaster(const std::string& host, int port);
    bool sendCommand(const std::string& cmd);
    bool readFromMaster();
    void advanceHandshake(const std::string& reply);
    void closeConnection();

    void handleMasterIO();

    void setCommandCallback(CommandCallback cb) {
        onCommand = std::move(cb);
    }

    int getFd() const {
        return master.fd;
    }
    ReplState getState() const {
        return master.state;
    }

  private:
    MasterConn master;
    int port;
    CommandCallback onCommand;

    void processIncomingData();
    void advanceState(const std::string& response);
};

#endif