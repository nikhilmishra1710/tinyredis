#ifndef REDIS_PERSIST_H
#define REDIS_PERSIST_H

#include <cstdint>
#include <string>
#include <utility>
#include <vector>

class RedisPersistence {
  public:
    RedisPersistence(const std::string& dir, const std::string& dbFileName);

    std::string getDir();
    std::string getDbFileName();

    std::vector<std::tuple<std::string, std::string, int>> loadDataset();

  private:
    std::string dir;
    std::string dbFileName;

    uint64_t read_length(std::ifstream& file, bool& is_encoded);
    std::string read_length_prefixed_string(std::ifstream& file);
};

#endif