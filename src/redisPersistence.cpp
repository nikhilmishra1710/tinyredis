#include "include/redisPersistence.hpp"
#include "include/logger_macro.hpp"
#include <cstdint>
#include <fstream>
#include <string>
#include <utility>
#include <vector>

RedisPersistence::RedisPersistence(const std::string& dir_, const std::string& dbFileName_)
    : dir(dir_), dbFileName(dbFileName_) {
}

std::string RedisPersistence::getDir() {
    return dir;
}

std::string RedisPersistence::getDbFileName() {
    return dbFileName;
}

std::vector<std::pair<std::string, std::string>> RedisPersistence::loadDataset() {
    std::vector<std::pair<std::string, std::string>> state;
    std::ifstream rdbFile(dir + "/" + dbFileName, std::ios::binary);
    if (!rdbFile.is_open()) {
        return state;
    }

    char header[5];
    rdbFile.read(header, 5);
    if (std::string(header, 5) != "REDIS") {
        LOG_WARN("Invalid RDB file header got: ", header);
        return state;
    }

    rdbFile.ignore(4);

    while (true) {
        uint8_t opcode;
        rdbFile.read((char*) &opcode, 1);
        LOG_INFO("Opcode: ", std::hex, int(opcode));
        if (opcode == 0xFF) {
            break;
        } else if (opcode == 0xfe) {
            uint8_t db_num;
            rdbFile.read((char*) &db_num, 1);
            uint8_t op;
            rdbFile.read((char*) &op, 1);
            LOG_INFO("0xFE db_num: ", db_num, " op: ", op);
            bool is_encoded = false;
            int hash_size = read_length(rdbFile, is_encoded);
            int exp_size = read_length(rdbFile, is_encoded);
            LOG_INFO("Size of hash table: ", hash_size, " expiry: ", exp_size);
        } else if (opcode == 0x00) {
            // String key-value pair
            std::string key = read_length_prefixed_string(rdbFile);
            std::string value = read_length_prefixed_string(rdbFile);
            LOG_INFO("Read key: ", key, " value: ", value);
            state.push_back({key, value});
        } else {
            LOG_WARN("Unknown_opcode: ", std::hex, (int) opcode);
        }
    }
    return state;
}

uint64_t RedisPersistence::read_length(std::ifstream& file, bool& is_encoded) {
    uint8_t first;
    file.read(reinterpret_cast<char*>(&first), 1);

    uint8_t type = (first & 0xC0) >> 6; // Top 2 bits
    is_encoded = false;
    LOG_INFO("First: ", std::to_string(first), " Type: ", std::to_string(type));
    if (type == 0b00) {
        // 6-bit length
        return first & 0x3F;
    } else if (type == 0b01) {
        // 14-bit length
        uint8_t next;
        file.read(reinterpret_cast<char*>(&next), 1);
        return ((first & 0x3F) << 8) | next;
    } else if (type == 0b10) {
        // 32-bit length
        uint32_t len;
        file.read(reinterpret_cast<char*>(&len), 4);
        return len;
    } else {
        // 11 → encoded (not needed yet)
        is_encoded = true;
        return first & 0x3F;
    }
}

std::string RedisPersistence::read_length_prefixed_string(std::ifstream& file) {
    bool is_encoded = false;
    uint64_t length = read_length(file, is_encoded);

    if (is_encoded) {
        // Codecrafters doesn’t require handling special encodings yet.
        throw std::runtime_error("Encoded strings not supported yet");
    }

    std::string result(length, '\0');
    file.read(result.data(), length);
    return result;
}