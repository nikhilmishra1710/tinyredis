#include "include/logger_macro.hpp"
#include "include/redisServer.hpp"
#include "include/redisStore.hpp"
#include "include/replicationManager.hpp"

int main(int argc, char* argv[]) {
    LOG_DEBUG("Starting Redis Server");
    int port = 6379;
    std::string master;
    for (int i = 1; i < argc; i++) {
        if (std::string(argv[i]) == "--port" || std::string(argv[i]) == "-p") {
            port = std::stoi(std::string(argv[i + 1]));
            i++;
        } else if (std::string(argv[i]) == "--replicaof") {
            master = argv[i + 1];
            i++;
        }
    }
    RedisStore store;
    ReplicationManager repl(port);
    RedisServer server(port, store, repl);
    if (!master.empty()) {
        server.setup_master_server(master);
    }
    server.start();
    return 0;
}