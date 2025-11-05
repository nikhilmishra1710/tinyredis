#include "include/redisValue.hpp"

StringValue::StringValue(std::string val) {
    data = std::move(val);
}

std::string StringValue::type() {
    return "string";
}

ListValue::ListValue() {
    elements.resize(0);
}

std::string ListValue::type() {
    return "list";
}

std::string StreamValue::type() {
    return "stream";
}

std::string SortedSetValue::type() {
    return "zset";
}