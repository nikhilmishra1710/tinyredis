#ifndef REDIS_VALUE_H
#define REDIS_VALUE_H

#include <cstdint>
#include <deque>
#include <map>
#include <set>
#include <string>
#include <unordered_map>
#include <utility>

typedef enum { STRING, LIST, STREAM, SORTED_SET } RedisValueType;

class RedisValue {
  public:
    ~RedisValue() = default;
    virtual std::string type() = 0;
};

class StringValue : public RedisValue {
  public:
    std::string data;
    explicit StringValue(std::string val);
    std::string type() override;
};

class ListValue : public RedisValue {
  public:
    std::deque<std::string> elements;
    explicit ListValue();
    std::string type() override;
};

class StreamValue : public RedisValue {
  public:
    std::map<std::pair<uint64_t, uint64_t>, std::deque<std::pair<std::string, std::string>>> stream;
    std::string type() override;
};

class SortedSetValue : public RedisValue {
  public:
    std::map<double, std::set<std::string>> score_members;
    std::unordered_map<std::string, double> members_score;
    std::string type() override;
};

#endif