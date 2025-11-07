#include "include/utils.hpp"
#include <iomanip>
#include <openssl/sha.h>
#include <sstream>
#include <stdexcept>
#include <string>

std::string hex_to_binary(const std::string& hex) {
    std::string bin;
    bin.reserve(hex.size() / 2);

    auto hex_value = [](char c) -> int {
        if (c >= '0' && c <= '9')
            return c - '0';
        if (c >= 'a' && c <= 'f')
            return c - 'a' + 10;
        if (c >= 'A' && c <= 'F')
            return c - 'A' + 10;
        throw std::invalid_argument("Invalid hex character");
    };

    if (hex.size() % 2 != 0)
        throw std::invalid_argument("Hex string must have even length");

    for (size_t i = 0; i < hex.size(); i += 2) {
        unsigned char byte = (hex_value(hex[i]) << 4) | hex_value(hex[i + 1]);
        bin.push_back(static_cast<char>(byte));
    }

    return bin;
}

std::string sha256(const std::string& input) {
    unsigned char hash[SHA256_DIGEST_LENGTH];
    SHA256_CTX sha256;
    SHA256_Init(&sha256);
    SHA256_Update(&sha256, input.c_str(), input.size());
    SHA256_Final(hash, &sha256);

    std::ostringstream oss;
    for (int i = 0; i < SHA256_DIGEST_LENGTH; ++i) {
        oss << std::hex << std::setw(2) << std::setfill('0') << (int) hash[i];
    }
    return oss.str();
}