#include "include/respParser.hpp"
#include <iostream>
#include <stdexcept>
#include <string>

const std::string CRLF = "\r\n";

std::string RESPParser::simple_string(std::string str) {
  return "+" + str + CRLF;
}

std::string RESPParser::null_string() { return "$-1\r\n"; }

std::string RESPParser::bulk_string(std::string str) {
  return "$" + std::to_string(str.size()) + CRLF + str + CRLF;
}

std::string RESPParser::number(int num) {
  return ":" + std::to_string(num) + CRLF;
}

std::string RESPParser::error_string(std::string str) {
  return "-ERR " + str + CRLF;
}

std::string RESPParser::array(const std::vector<std::string> &elements) {
  std::string response = "*" + std::to_string(elements.size()) + CRLF;
  for (const auto &ele : elements) {
    response += bulk_string(ele);
  }
  return response;
}

int RESPParser::parse_number(const std::string &input, size_t &pos) {
  size_t end = input.find(CRLF, pos);
  if (end == std::string::npos)
    throw std::runtime_error("Malformed number");
  int num = std::stoi(input.substr(pos, end - pos));
  pos = end + 2;
  return num;
}

std::vector<std::string> RESPParser::parse_resp(const std::string &input) {
  size_t pos = 0;
  return parse_array_internal(input, pos);
}

std::string RESPParser::parse_bulk_string(const std::string &input,
                                          size_t &pos) {
  if (input[pos] != '$') {
    std::cout << "input[" << pos << "]: " << input[pos] << std::endl;
    throw std::runtime_error("Expected $ for bulk string");
  }
  ++pos;
  int len = parse_number(input, pos);
  std::string s = input.substr(pos, len);
  std::cout<<"len: "<<len<<" s: "<<s<<std::endl;
  pos += len + 2;
  return s;
}

std::vector<std::string>
RESPParser::parse_array_internal(const std::string &input, size_t &pos) {
  if (input[pos] != '*')
    throw std::runtime_error("Expected * for array");
  ++pos;
  int array_size = parse_number(input, pos);
  std::vector<std::string> result;
  for (int i = 0; i < array_size; ++i) {
    result.push_back(parse_bulk_string(input, pos));
  }
  return result;
}