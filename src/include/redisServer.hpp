#include <arpa/inet.h>
#include <chrono>
#include <cstring>
#include <deque>
#include <fcntl.h>
#include <netinet/in.h>
#include <optional>
#include <string>
#include <sys/socket.h>
#include <sys/types.h>
#include <unistd.h>
#include <unordered_map>
#include <variant>
#include <vector>

struct StoreValue {
  std::variant<std::string, std::deque<std::string>> value;
  std::optional<std::chrono::steady_clock::time_point> ttl_ms;
};

class RedisServer {
public:
  RedisServer(int port);
  void start();

private:
  int port;
  int server_fd;
  std::unordered_map<std::string, StoreValue> store;

  void setup_server_socket();
  int accept_client();

  // Returns true if client still connected, false if disconnected
  bool handle_client(int client_fd);

  // Store functions
  bool set(const std::string &key, const std::string &value,
           std::chrono::milliseconds ttl_ms);
  std::optional<std::string> get(std::string key);
  int rpush(const std::string &key, const std::vector<std::string> &value);
  int lpush(const std::string &key, const std::vector<std::string> &values);
  std::vector<std::string> lrange(const std::string &key, int start, int end);
  int llen(const std::string &key);
  std::optional<std::vector<std::string>> lpop(const std::string &key, int ele_to_pop);
};
