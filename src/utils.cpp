#include "include/utils.hpp"
#include <stdexcept>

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