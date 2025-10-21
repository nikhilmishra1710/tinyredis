#include "include/redisServer.hpp"

int main() {
  RedisServer server(6379);
  server.start();
  return 0;
}