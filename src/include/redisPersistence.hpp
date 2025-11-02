#ifndef REDIS_PERSIST_H
#define REDIS_PERSIST_H

#include <string>

class RedisPersistence {
public:
    RedisPersistence(const std::string& dir, const std::string& dbFileName);

    std::string getDir();
    std::string getDbFileName();
private:
    std::string dir;
    std::string dbFileName;
};

#endif