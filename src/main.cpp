#include "include/logger_macro.hpp"
#include "include/redisServer.hpp"
#include "include/redisStore.hpp"

int main(int argc, char* argv[]) {
    LOG_DEBUG("Starting Redis Server");
    int port;
    for(int i=1; i<argc; i++) {
        if(std::string(argv[i]) == "--port") {
            port = std::stoi(std::string(argv[i+1]));
            i++;
        }
    }
    RedisStore store;
    RedisServer server(port, store);
    server.start();
    return 0;
}