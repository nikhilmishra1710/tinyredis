#ifndef REDIS_PERSIST_H
#define REDIS_PERSIST_H

#include <cstdint>
#include <fstream>
#include <string>
#include <tuple>
#include <vector>

using DatasetEntry = std::tuple<std::string, std::string, int64_t>;

class RedisPersistence {
  public:
    RedisPersistence(const std::string& dir, const std::string& dbFileName);

    std::string getDir();
    std::string getDbFileName();

    std::vector<DatasetEntry> loadDataset();
    bool saveDataset(const std::vector<DatasetEntry>& state);

  private:
    std::string dir;
    std::string dbFileName;

    uint64_t read_length(std::ifstream& file, bool& is_encoded);
    std::string read_length_prefixed_string(std::ifstream& file);
    void write_length(std::ofstream& file, uint64_t length);
    void write_length_prefixed_string(std::ofstream& file, const std::string& value);
};

#endif