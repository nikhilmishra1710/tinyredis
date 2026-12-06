#include "include/logger_macro.hpp"
#include "include/pubSubManager.hpp"
#include "include/redisPersistence.hpp"
#include "include/redisServer.hpp"
#include "include/redisStore.hpp"
#include "include/replicationManager.hpp"
#include "include/utils.hpp"

int main(int argc, char* argv[]) {
    LOG_DEBUG("Starting Redis Server");
    int port = 6379;
    std::string master;
    std::string dir = "/tmp/redis-data";
    std::string dbFileName = "data.rdb";
    for (int i = 1; i < argc; i++) {
        std::string arg = argv[i];
        bool has_value = i + 1 < argc;
        if (arg == "--port" || arg == "-p") {
            auto parsed = has_value ? parse_int32(argv[i + 1]) : std::nullopt;
            if (!parsed.has_value() || parsed.value() <= 0 || parsed.value() > 65535) {
                LOG_ERROR("Invalid port argument");
                return 1;
            }
            port = parsed.value();
            i++;
        } else if (arg == "--replicaof") {
            if (!has_value) {
                LOG_ERROR("--replicaof requires a value");
                return 1;
            }
            master = argv[i + 1];
            i++;
        } else if (arg == "--dir") {
            if (!has_value) {
                LOG_ERROR("--dir requires a value");
                return 1;
            }
            dir = std::string(argv[i + 1]);
            i++;
        } else if (arg == "--dbfilename") {
            if (!has_value) {
                LOG_ERROR("--dbfilename requires a value");
                return 1;
            }
            dbFileName = std::string(argv[i + 1]);
            i++;
        }
    }
    RedisStore store;
    RedisPersistence persist(dir, dbFileName);
    ReplicationManager repl(port);
    PubSubManager pubSub;
    RedisServer server(port, store, repl, persist, pubSub);
    if (!master.empty()) {
        server.setup_master_server(master);
    }
    server.start();
    return 0;
}