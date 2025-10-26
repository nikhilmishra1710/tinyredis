#include "include/logger_macro.hpp"
#include "include/redisServer.hpp"
#include "include/redisStore.hpp"

int main() {
  LOG_DEBUG("Starting Redis Server");
  RedisStore store;
  RedisServer server(6379, store);
  server.start();
  return 0;
}