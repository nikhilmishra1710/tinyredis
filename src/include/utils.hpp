#ifndef UTILS_H
#define UTILS_H

#include <cstdint>
#include <optional>
#include <string>

std::string hex_to_binary(const std::string& hex);
std::string sha256(const std::string& input);

// Strict, non-throwing parsers: the whole string must be consumed.
std::optional<int64_t> parse_int64(const std::string& input);
std::optional<int> parse_int32(const std::string& input);
std::optional<uint64_t> parse_uint64(const std::string& input);
std::optional<double> parse_double(const std::string& input);

// Sends the whole buffer on fd, handling partial writes, EINTR and EAGAIN
// (waiting briefly for writability). Uses MSG_NOSIGNAL so a closed peer
// cannot kill the process with SIGPIPE. Returns false on fatal error.
bool send_all(int fd, const std::string& data);

#endif