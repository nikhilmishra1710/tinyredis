#include "include/respParser.hpp"
#include "include/logger_macro.hpp"
#include <cstddef>
#include <stdexcept>
#include <string>

const std::string CRLF = "\r\n";

std::string RESPParser::simple_string(std::string str) {
    return "+" + str + CRLF;
}

std::string RESPParser::null_string() {
    return "$-1\r\n";
}

std::string RESPParser::null_array() {
    return "*-1\r\n";
}

std::string RESPParser::bulk_string(std::string str) {
    return "$" + std::to_string(str.size()) + CRLF + str + CRLF;
}

std::string RESPParser::number(int num) {
    return ":" + std::to_string(num) + CRLF;
}

std::string RESPParser::error_string(std::string str) {
    return "-ERR " + str + CRLF;
}

std::string RESPParser::array(const std::vector<std::string>& elements) {
    std::string response = "*" + std::to_string(elements.size()) + CRLF;
    for (const auto& ele : elements) {
        response += bulk_string(ele);
    }
    return response;
}

std::string RESPParser::stream(
    const std::vector<std::pair<std::pair<uint64_t, uint64_t>,
                                std::deque<std::pair<std::string, std::string>>>>& elements) {
    if (elements.size() == 0) {
        return "*0\r\n";
    }
    std::string response;
    response = "*" + std::to_string(elements.size()) + CRLF;
    for (const auto ele : elements) {
        std::string inner;
        inner = "*2" + CRLF;
        inner +=
            bulk_string(std::to_string(ele.first.first) + "-" + std::to_string(ele.first.second));
        inner += "*" + std::to_string(ele.second.size() * 2) + CRLF;
        LOG_DEBUG("Size of deque: ", std::to_string(ele.second.size() * 2));
        for (const auto el : ele.second) {
            inner += bulk_string(el.first);
            inner += bulk_string(el.second);
            LOG_DEBUG("first: ", el.first, " second: ", el.second);
        }
        response += inner;
    }

    return response;
}

std::string RESPParser::xread(
    std::vector<std::pair<std::string,
                          std::vector<std::pair<std::pair<uint64_t, uint64_t>,
                                                std::deque<std::pair<std::string, std::string>>>>>>&
        elements) {
    std::string response;
    response += "*" + std::to_string(elements.size()) + CRLF;
    for (const auto ele : elements) {
        response += "*2" + CRLF;
        response += bulk_string(ele.first);
        response += "*1" + CRLF;
        for (const auto el : ele.second) {
            response += "*2" + CRLF;
            response +=
                bulk_string(std::to_string(el.first.first) + "-" + std::to_string(el.first.second));
            response += "*" + std::to_string(el.second.size() * 2) + CRLF;
            for (const auto& [e1, e2] : el.second) {
                response += bulk_string(e1);
                response += bulk_string(e2);
            }
        }
    }

    return response;
}

std::string RESPParser::subscribe(std::tuple<std::string, std::string, int> elements) {
    std::string response = "*3" + CRLF;
    response += bulk_string(std::get<0>(elements));
    response += bulk_string(std::get<1>(elements));
    response += number(std::get<2>(elements));

    return response;
}

int RESPParser::parse_number(const std::string& input, size_t& pos) {
    size_t end = input.find(CRLF, pos);
    if (end == std::string::npos)
        throw std::runtime_error("Malformed number");
    int num = std::stoi(input.substr(pos, end - pos));
    pos = end + 2;
    return num;
}

std::vector<std::string> RESPParser::parse_resp(const std::string& input) {
    size_t pos = 0;
    return parse_array_internal(input, pos);
}

std::vector<std::vector<std::string>> RESPParser::parse_multi_resp(const std::string& resp) {
    size_t pos = 0;
    std::vector<std::vector<std::string>> result;
    while (pos < resp.size()) {
        result.push_back(parse_array_internal(resp, pos));
        LOG_INFO("resp size: ", std::to_string(resp.size()), " pos: ", std::to_string(pos),
                 " result size: ", result.size());
    }

    return result;
}

std::string RESPParser::parse_bulk_string(const std::string& input, size_t& pos) {
    if (input[pos] != '$') {
        throw std::runtime_error("Expected $ for bulk string");
    }
    ++pos;
    int len = parse_number(input, pos);
    std::string s = input.substr(pos, len);
    pos += len + 2;
    return s;
}

std::vector<std::string> RESPParser::parse_array_internal(const std::string& input, size_t& pos) {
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

std::string RESPParser::decode(const std::string& response) {
    size_t idx = 0;
    std::string result;
    while (idx < response.size()) {
        switch (response[idx]) {
        case '+':
            result += decode_simple_string(response, idx);
            break;
        }
    }

    return result;
}

std::string RESPParser::decode_simple_string(const std::string& response, size_t& idx) {
    std::string result;
    idx++; // Consume +
    while (idx + 1 < response.size() && !(response[idx] == '\r' && response[idx + 1] == '\n')) {
        result += response[idx];
    }
    idx += 2;
    return result;
}

std::string RESPParser::geopos(const std::vector<std::pair<double, double>>& elements) {
    std::string response;
    response = "*" + std::to_string(elements.size()) + CRLF;
    for (const auto ele : elements) {
        if (ele.first == 360)
            response += "*-1\r\n";
        else {
            std::ostringstream oss;
            oss << std::fixed << std::setprecision(17) << ele.first;
            std::string lat = oss.str();
            oss.str("");
            oss.clear();
            oss << std::fixed << std::setprecision(17) << ele.second;
            std::string lng = oss.str();
            response += array({lat, lng});
        }
    }
    LOG_INFO("GEOPOS: ", response);
    return response;
}