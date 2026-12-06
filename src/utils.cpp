#include "include/utils.hpp"
#include <cerrno>
#include <charconv>
#include <cstdlib>
#include <iomanip>
#include <limits>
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

std::optional<int64_t> parse_int64(const std::string& input) {
    if (input.empty())
        return std::nullopt;
    int64_t value = 0;
    auto [ptr, ec] = std::from_chars(input.data(), input.data() + input.size(), value);
    if (ec != std::errc() || ptr != input.data() + input.size())
        return std::nullopt;
    return value;
}

std::optional<int> parse_int32(const std::string& input) {
    if (input.empty())
        return std::nullopt;
    int value = 0;
    auto [ptr, ec] = std::from_chars(input.data(), input.data() + input.size(), value);
    if (ec != std::errc() || ptr != input.data() + input.size())
        return std::nullopt;
    return value;
}

std::optional<uint64_t> parse_uint64(const std::string& input) {
    if (input.empty())
        return std::nullopt;
    uint64_t value = 0;
    auto [ptr, ec] = std::from_chars(input.data(), input.data() + input.size(), value);
    if (ec != std::errc() || ptr != input.data() + input.size())
        return std::nullopt;
    return value;
}

std::optional<double> parse_double(const std::string& input) {
    if (input.empty())
        return std::nullopt;
    errno = 0;
    char* end = nullptr;
    double value = std::strtod(input.c_str(), &end);
    if (end != input.c_str() + input.size() || errno == ERANGE)
        return std::nullopt;
    return value;
}