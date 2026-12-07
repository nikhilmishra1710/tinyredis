#include "pubSubManager.hpp"
#include "redisPersistence.hpp"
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

const std::unordered_map<std::string, uint32_t> flag_value = {{"nopass", 1}};

enum BlockType { WAIT, BLPOP, XREAD, NONE };

struct AuthDetails {
    uint32_t flags;
    std::string hashed_password;
};

struct ClientState {
    int client_fd;
    std::string key;
    std::pair<u_int64_t, u_int64_t> id;
    double timeout;
    std::chrono::steady_clock::time_point start;
    BlockType block_type = BlockType::NONE;
    bool multi = false;
    std::vector<std::vector<std::string>> commands;
    int num_replicas = 0;
    uint64_t wait_target_offset = 0;

    bool is_subscribed = false;
    std::string recv_buffer;
    // All (key, id) pairs a blocked XREAD client is waiting on.
    std::vector<std::pair<std::string, std::pair<uint64_t, uint64_t>>> xread_keys;
};

struct SlaveState {
    int fd;
    std::string write_buffer;
    size_t repl_offset = 0; // bytes processed by slave
    bool ack_pending = false;
};

class RedisServer {
  public:
    RedisServer(int port, RedisStore& store_, ReplicationManager& repl_, RedisPersistence& persist_,
                PubSubManager& pubSub_);
    void start();
    void setup_master_server(const std::string& master);

  private:
    int port;
    ServerRole role;
    std::string master_repl_id;
    std::pair<std::string, int> master_port;
    uint64_t master_repl_offset;
    std::string default_user;
    int server_fd;

    RedisStore& redisStore;
    ReplicationManager& repl;
    RedisPersistence& persist;
    PubSubManager& pubSub;

    std::map<int, SlaveState> slave_fds;
    std::unordered_map<int, ClientState> client_state;
    std::unordered_map<int, std::string> client_auth;
    std::unordered_map<std::string, AuthDetails> user_auth_details;
    std::unordered_map<std::string, std::deque<int>> blocked_clients;

    void setup_server_socket();
    int accept_client();

    // Returns true if client still connected, false if disconnected
    bool handle_client(int client_fd);
    void process_client_command(int client_fd, const std::string& request);
    std::string execute_command(int client_fd, std::vector<std::string> request_array);
    std::string execute_command_sub_mode(int client_fd, std::vector<std::string> request_array);

    void check_blocked_clients(int client_fd, const std::string& key);
    void check_blocked_clients_timeout();

    bool is_write_command(const std::string& cmd);
};
