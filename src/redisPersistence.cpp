#include "include/redisPersistence.hpp"
#include <string>

RedisPersistence::RedisPersistence(const std::string& dir_, const std::string& dbFileName_)
    : dir(dir_), dbFileName(dbFileName_) {
}

std::string RedisPersistence::getDir() {
    return dir;
}

std::string RedisPersistence::getDbFileName() {
    return dbFileName;
}