#include "redisStore.hpp"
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

enum class BlockType{ BLPOP, XREAD, NONE };

struct ClientState {
    int client_fd;
    std::string key;
    std::pair<u_int64_t, u_int64_t> id;
    double timeout;
    std::chrono::steady_clock::time_point start;
    BlockType block_type = BlockType::NONE;
};

class RedisServer {
  public:
    RedisServer(int port, RedisStore& store_);
    void start();

  private:
    int port;
    int server_fd;
    RedisStore& redisStore;
    std::unordered_map<int, ClientState> client_state;
    std::unordered_map<std::string, std::deque<int>> blocked_clients;

    void setup_server_socket();
    int accept_client();

    // Returns true if client still connected, false if disconnected
    bool handle_client(int client_fd);

    void check_blocked_clients(int client_fd, const std::string& key);
};
