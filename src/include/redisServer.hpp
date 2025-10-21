#include <arpa/inet.h>
#include <cstring>
#include <fcntl.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <unistd.h>

class RedisServer {
public:
  RedisServer(int port);
  void start();

private:
  int port;
  int server_fd;

  void setup_server_socket();
  int accept_client();
  // Returns true if client still connected, false if disconnected
  bool handle_client(int client_fd);
};
