#ifndef REDIS_VALUE_H
#define REDIS_VALUE_H

#include <deque>
#include <string>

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

#endif