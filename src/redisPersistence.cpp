#include "include/redisPersistence.hpp"
#include "include/logger_macro.hpp"
#include <cstdint>
#include <fstream>
#include <string>
#include <vector>
#include <iostream>

// Simple debug logging for test harness
#define TEST_LOG_DEBUG(...) do { std::cerr << "[TEST DEBUG] " << __VA_ARGS__ << std::endl; } while(0)

RedisPersistence::RedisPersistence(const std::string& dir_, const std::string& dbFileName_)
    : dir(dir_), dbFileName(dbFileName_) {
}

std::string RedisPersistence::getDir() {
    return dir;
}

std::string RedisPersistence::getDbFileName() {
    return dbFileName;
}

std::vector<std::tuple<std::string, std::string, int>> RedisPersistence::loadDataset() {
    std::vector<std::tuple<std::string, std::string, int>> state;
    std::string fullPath = dir + "/" + dbFileName;
    TEST_LOG_DEBUG("Loading RDB from: " + fullPath);
    std::ifstream rdbFile(fullPath, std::ios::binary);
    if (!rdbFile.is_open()) {
        TEST_LOG_DEBUG("RDB file not found or cannot be opened: " + fullPath);
        return state;
    }
    TEST_LOG_DEBUG("RDB file opened successfully");

    char header[5];
    rdbFile.read(header, 5);
    if (std::string(header, 5) != "REDIS") {
        LOG_WARN("Invalid RDB file header got: ", header);
        return state;
    }

    rdbFile.ignore(4);
    // Current time is re-read for each entry (below): computing it once would
    // make TTLs of later entries too short on a long load.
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
        } else if (opcode == 0xFD) {
            // Expire time in seconds
            uint32_t expire_s = 0;
            rdbFile.read(reinterpret_cast<char*>(&expire_s), 4);

            // Next byte is the type opcode (usually 0x00 for string)
            uint8_t type;
            rdbFile.read(reinterpret_cast<char*>(&type), 1);

            if (type == 0x00) {
                std::string key = read_length_prefixed_string(rdbFile);
                std::string value = read_length_prefixed_string(rdbFile);
                int64_t now_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                                     std::chrono::system_clock::now().time_since_epoch())
                                     .count();
                int64_t ttl_ms_int = static_cast<int64_t>(expire_s) * 1000 - now_ms;
                LOG_INFO("Read key: ", key, " value: ", value,
                         " expire_s: ", std::to_string(ttl_ms_int));
                if (ttl_ms_int <= 0) {
                    ttl_ms_int = 0;
                    LOG_INFO("Skipping");
                    continue;
                }
                state.push_back({key, value, ttl_ms_int});
            } else {
                LOG_WARN("Unexpected type after 0xFD: 0x", std::hex, (int) type);
            }
        } else if (opcode == 0xFC) {
            // Expire time in milliseconds
            uint64_t expire_ms = 0;
            rdbFile.read(reinterpret_cast<char*>(&expire_ms), 8);

            // Next byte is the type opcode (usually 0x00 for string)
            uint8_t type;
            rdbFile.read(reinterpret_cast<char*>(&type), 1);

            if (type == 0x00) {
                std::string key = read_length_prefixed_string(rdbFile);
                std::string value = read_length_prefixed_string(rdbFile);
                int64_t now_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                                     std::chrono::system_clock::now().time_since_epoch())
                                     .count();
                int64_t ttl_ms_int = static_cast<int64_t>(expire_ms) - now_ms;
                LOG_INFO("Read key: ", key, " value: ", value,
                         " expire_ms: ", std::to_string(expire_ms));
                if (ttl_ms_int < 0) {
                    ttl_ms_int = 0;
                    LOG_INFO("Skipping");
                    continue;
                }
                state.push_back({key, value, (int) ttl_ms_int});
            } else {
                LOG_WARN("Unexpected type after 0xFC: 0x", std::hex, (int) type);
            }
        } else if (opcode == 0x00) {
            // String key-value pair
            std::string key = read_length_prefixed_string(rdbFile);
            std::string value = read_length_prefixed_string(rdbFile);
            LOG_INFO("Read key: ", key, " value: ", value);
            state.push_back({key, value, -1});
        } else {
            LOG_WARN("Unknown_opcode: ", std::hex, (int) opcode);
        }
    }

    rdbFile.close();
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