#ifndef UTILS_H
#define UTILS_H

#include <string>

std::string hex_to_binary(const std::string& hex);
std::string sha256(const std::string& input);

#endif