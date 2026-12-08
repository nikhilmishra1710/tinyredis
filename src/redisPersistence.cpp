#include "include/redisPersistence.hpp"
#include "include/logger_macro.hpp"
#include <cstdint>
#include <fstream>
#include <iostream>
#include <string>
#include <vector>

// Simple debug logging for test harness
#define TEST_LOG_DEBUG(...)                                                                        \
    do {                                                                                           \
        std::cerr << "[TEST DEBUG] " << __VA_ARGS__ << std::endl;                                  \
    } while (0)

RedisPersistence::RedisPersistence(const std::string& dir_, const std::string& dbFileName_)
    : dir(dir_), dbFileName(dbFileName_) {
}

std::string RedisPersistence::getDir() {
    return dir;
}

std::string RedisPersistence::getDbFileName() {
    return dbFileName;
}

std::vector<DatasetEntry> RedisPersistence::loadDataset() {
    std::vector<DatasetEntry> state;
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
    int current_db = -1;
    while (true) {
        uint8_t opcode;
        rdbFile.read((char*) &opcode, 1);
        if (!rdbFile) {
            break;
        }
        LOG_INFO("Opcode: ", std::hex, int(opcode));
        if (opcode == 0xFF) {
            break;
        } else if (opcode == 0xfe) {
            uint8_t db_num;
            rdbFile.read((char*) &db_num, 1);
            bool is_encoded = false;
            int hash_size = (int) read_length(rdbFile, is_encoded);
            int exp_size = (int) read_length(rdbFile, is_encoded);
            LOG_INFO("0xFE db_num: ", db_num, " hash: ", hash_size, " expiry: ", exp_size);
            current_db = db_num;
        } else if (opcode == 0x00) {
            // String key-value pair
            std::string key = read_length_prefixed_string(rdbFile);
            std::string value = read_length_prefixed_string(rdbFile);
            LOG_INFO("Read key: ", key, " value: ", value);
            if (current_db == 0) {
                state.push_back({key, value, -1});
            }
        } else if (opcode == 0xFD || opcode == 0xFC) {
            // Expire time in seconds (0xFD) or milliseconds (0xFC)
            uint64_t expire_at = 0;
            if (opcode == 0xFD) {
                // Expire time in seconds
                uint32_t expire_s = 0;
                rdbFile.read(reinterpret_cast<char*>(&expire_s), 4);
                expire_at = static_cast<uint64_t>(expire_s) * 1000;
            } else {
                // Expire time in milliseconds
                uint64_t expire_ms = 0;
                rdbFile.read(reinterpret_cast<char*>(&expire_ms), 8);
                expire_at = expire_ms;
            }

            // Next byte is the type opcode (usually 0x00 for string)
            uint8_t type;
            rdbFile.read((char*) &type, 1);

            if (type == 0x00) {
                std::string key = read_length_prefixed_string(rdbFile);
                std::string value = read_length_prefixed_string(rdbFile);
                int64_t now_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                                     std::chrono::system_clock::now().time_since_epoch())
                                     .count();
                int64_t ttl_ms = static_cast<int64_t>(expire_at) - now_ms;
                bool expired = ttl_ms <= 0;
                LOG_INFO("Read key: ", key, " value: ", value,
                         " expire_at: ", std::to_string(expire_at));
                if (!expired && current_db == 0) {
                    state.push_back({key, value, ttl_ms});
                }
            } else {
                LOG_WARN("Unexpected type after 0x", std::hex, (int) opcode, ": 0x", std::hex,
                         (int) type);
            }
        } else {
            LOG_WARN("Unknown_opcode: ", std::hex, (int) opcode);
        }
    }

    rdbFile.close();
    return state;
}

bool RedisPersistence::saveDataset(const std::vector<DatasetEntry>& state) {
    std::string fullPath = dir + "/" + dbFileName;
    std::ofstream rdbFile(fullPath, std::ios::binary | std::ios::trunc);
    if (!rdbFile.is_open()) {
        LOG_ERROR("Unable to open RDB file for writing: ", fullPath);
        return false;
    }

    rdbFile.write("REDIS", 5);
    rdbFile.write("0009", 4);

    uint8_t opcode = 0xFE;
    rdbFile.write(reinterpret_cast<char*>(&opcode), 1);
    uint8_t db_num = 0;
    rdbFile.write(reinterpret_cast<char*>(&db_num), 1);
    write_length(rdbFile, state.size());
    uint64_t expiry_count = 0;
    for (const auto& entry : state) {
        if (std::get<2>(entry) >= 0) {
            ++expiry_count;
        }
    }
    write_length(rdbFile, expiry_count);

    int64_t now_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                         std::chrono::system_clock::now().time_since_epoch())
                         .count();
    for (const auto& [key, value, ttl_ms] : state) {
        if (ttl_ms >= 0) {
            opcode = 0xFC;
            rdbFile.write(reinterpret_cast<char*>(&opcode), 1);
            uint64_t expire_at_ms = static_cast<uint64_t>(now_ms + ttl_ms);
            rdbFile.write(reinterpret_cast<char*>(&expire_at_ms), 8);
        }

        opcode = 0x00;
        rdbFile.write(reinterpret_cast<char*>(&opcode), 1);
        write_length_prefixed_string(rdbFile, key);
        write_length_prefixed_string(rdbFile, value);
    }

    opcode = 0xFF;
    rdbFile.write(reinterpret_cast<char*>(&opcode), 1);
    uint64_t checksum = 0;
    rdbFile.write(reinterpret_cast<char*>(&checksum), 8);
    rdbFile.close();
    return !rdbFile.fail();
}

void RedisPersistence::write_length(std::ofstream& file, uint64_t length) {
    if (length < 64) {
        uint8_t encoded = static_cast<uint8_t>(length);
        file.write(reinterpret_cast<char*>(&encoded), 1);
    } else if (length < 16384) {
        uint8_t first = 0x40 | ((length >> 8) & 0x3F);
        uint8_t second = length & 0xFF;
        file.write(reinterpret_cast<char*>(&first), 1);
        file.write(reinterpret_cast<char*>(&second), 1);
    } else {
        uint8_t marker = 0x80;
        file.write(reinterpret_cast<char*>(&marker), 1);
        uint32_t encoded = static_cast<uint32_t>(length);
        file.write(reinterpret_cast<char*>(&encoded), 4);
    }
}

void RedisPersistence::write_length_prefixed_string(std::ofstream& file, const std::string& value) {
    write_length(file, value.size());
    file.write(value.data(), value.size());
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