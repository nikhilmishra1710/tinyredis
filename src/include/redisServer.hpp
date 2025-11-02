#include "redisStore.hpp"
#include "replicationManager.hpp"
#include <arpa/inet.h>
#include <chrono>
#include <cstring>
#include <deque>
#include <fcntl.h>
#include <netinet/in.h>
#include <string>
#include <sys/socket.h>
#include <sys/types.h>
#include <unistd.h>
#include <unordered_map>
#include <vector>

enum class ServerRole { MASTER, SLAVE };

const std::unordered_map<ServerRole, std::string> role_map = {{ServerRole::MASTER, "master"},
                                              {ServerRole::SLAVE, "slave"}};

enum class BlockType { BLPOP, XREAD, NONE };

struct ClientState {
    int client_fd;
    std::string key;
    std::pair<u_int64_t, u_int64_t> id;
    double timeout;
    std::chrono::steady_clock::time_point start;
    BlockType block_type = BlockType::NONE;
    bool multi = false;
    std::vector<std::vector<std::string>> commands;
};

class RedisServer {
  public:
    RedisServer(int port, RedisStore& store_, ReplicationManager& repl_);
    void start();
    void setup_master_server(const std::string& master);

  private:
    int port;
    ServerRole role;
    std::string master_repl_id;
    std::pair<std::string, int> master_port;
    std::vector<int> slave_fds;
    int master_repl_offset;
    int server_fd;

    RedisStore& redisStore;
    ReplicationManager& repl;

    std::unordered_map<int, ClientState> client_state;
    std::unordered_map<std::string, std::deque<int>> blocked_clients;

    void setup_server_socket();
    int accept_client();

    // Returns true if client still connected, false if disconnected
    bool handle_client(int client_fd);
    std::string execute_command(int client_fd, std::vector<std::string> request_array);

    void check_blocked_clients(int client_fd, const std::string& key);
    void check_blocked_clients_timeout();

    bool is_write_command(const std::string& cmd);
};
