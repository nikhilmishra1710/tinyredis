#ifndef RESP_PARSER_H
#define RESP_PARSER_H

#include <cstdint>
#include <deque>
#include <string>
#include <utility>
#include <vector>

class RESPParser {
  public:
    static std::string simple_string(std::string str);
    static std::string null_string();
    static std::string null_array();
    static std::string bulk_string(std::string str);
    static std::string number(int num);
    static std::string error_string(std::string str);
    static std::string array(const std::vector<std::string>& elements);
    static std::string
    stream(const std::vector<std::pair<std::pair<uint64_t, uint64_t>,
                                       std::deque<std::pair<std::string, std::string>>>>& elements);
    static std::string xread(
        std::vector<std::pair<
            std::string, std::vector<std::pair<std::pair<uint64_t, uint64_t>,
                                               std::deque<std::pair<std::string, std::string>>>>>>&
            elements);
    static std::string subscribe(std::tuple<std::string, std::string, int> elements);
    static std::vector<std::string> parse_resp(const std::string& resp);
    static std::vector<std::vector<std::string>> parse_multi_resp(const std::string& resp);
    static std::string decode(const std::string& response);
    
    static std::string parse_bulk_string(const std::string& input, size_t& pos);

    // Returns the length of the first complete RESP frame at the start of input,
    // or 0 if the input does not yet contain a complete frame.
    static size_t complete_frame_length(const std::string& input);

    static std::string geopos(const std::vector<std::pair<double, double>>& elements);
  private:
    static bool try_frame_length(const std::string& input, size_t pos, size_t& end,
                                 bool in_array);
    static int parse_number(const std::string& input, size_t& pos);
    static std::vector<std::string> parse_array_internal(const std::string& input, size_t& pos);
    static std::vector<std::string> parse_value(const std::string& input, size_t& pos);
    static std::string parse_simple_string(const std::string& input, size_t& pos);
    static std::string parse_integer(const std::string& input, size_t& pos);

    static std::string decode_simple_string(const std::string& response, size_t& idx);
};

#endif