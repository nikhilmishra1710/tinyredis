#include "include/redisStore.hpp"
#include "include/logger_macro.hpp"
#include "include/redisValue.hpp"
#include <algorithm>
#include <chrono>
#include <memory>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <string>
#include <thread>
#include <vector>

RedisStore::RedisStore() : stop_cleaner(false) {
  cleaner_thread = std::thread(&RedisStore::cleanup_loop, this);
}

RedisStore::~RedisStore() {
  stop_cleaner = true;
  if (cleaner_thread.joinable())
    cleaner_thread.join();
}

// public functions

bool RedisStore::set(const std::string &key, const std::string &value,
                     std::chrono::milliseconds ttl_ms) {
  try {
    LOG_INFO("SET key: ", key, " value: ", value, " TTL: ", ttl_ms.count());
    std::unique_lock<std::shared_mutex> write_lock(store_lock);

    std::shared_ptr<StringValue> entity = std::make_shared<StringValue>(value);
    store[key] = entity;

    if (ttl_ms.count() > 0) {
      expiry[key] = std::chrono::steady_clock::now() + ttl_ms;
    } else {
      expiry.erase(
          key); // Delete expiry in case of overwritting without expiry param
    }

    return true;
  } catch (const std::exception &e) {
    LOG_ERROR("Error in set(): ", e.what());
    return false;
  }
}

std::optional<std::string> RedisStore::get(const std::string &key) {
  LOG_INFO("GET key: ", key);
  std::shared_lock<std::shared_mutex> read_lock(store_lock);
  auto it = store.find(key);
  if (it == store.end())
    return std::nullopt;

  if (!is_expired(key)) {
    auto &entry = it->second;
    if (entry->type() == "string") {
      std::shared_ptr<StringValue> ptr =
          std::dynamic_pointer_cast<StringValue>(entry);
      return ptr->data;
    } else {
      return std::nullopt;
    }
  } else {
    return std::nullopt;
  }
}

int RedisStore::rpush(const std::string &key,
                      const std::vector<std::string> &values) {
  try {
    LOG_INFO("RPUSH key: ", key, " values: ", values.size());
    std::unique_lock<std::shared_mutex> write_lock(store_lock);
    std::shared_ptr<ListValue> entry =
        std::dynamic_pointer_cast<ListValue>(store[key]);
    // Convert to list if not already a list
    if (!entry || entry->type() != "list") {
      entry = std::make_shared<ListValue>();
      store[key] = entry;
    }

    auto &dq = entry->elements;
    for (const auto &v : values)
      dq.push_back(v);

    return dq.size();
  } catch (const std::exception &e) {
    LOG_ERROR("Error Occured in RPUSH: ", e.what());
    return -1;
  }
}

int RedisStore::lpush(const std::string &key,
                      const std::vector<std::string> &values) {
  try {
    LOG_INFO("LPUSH key: ", key, " values: ", values.size());
    std::unique_lock<std::shared_mutex> write_lock(store_lock);
    std::shared_ptr<ListValue> entry =
        std::dynamic_pointer_cast<ListValue>(store[key]);
    // Convert to list if not already a list
    if (!entry || entry->type() != "list") {
      entry = std::make_shared<ListValue>();
      store[key] = entry;
    }

    auto &dq = entry->elements;
    for (auto it = values.begin(); it != values.end(); ++it) {
      dq.push_front(*it);
    }

    return dq.size();
  } catch (const std::exception &e) {
    std::cerr << "Error Occured in LPUSH: " << e.what() << std::endl;
    return -1;
  }
}

std::vector<std::string> RedisStore::lrange(const std::string &key, int start,
                                            int end) {
  LOG_INFO("LRANGE key: ", key, " start: ", start, " end: ", end);
  std::shared_lock<std::shared_mutex> write_lock(store_lock);
  std::shared_ptr<ListValue> entry =
      std::dynamic_pointer_cast<ListValue>(store[key]);
  std::vector<std::string> response;
  if (!entry) {
    return response;
  }

  std::deque<std::string> &element = entry->elements;
  size_t size = element.size();
  LOG_DEBUG("start: ", start, " end: ", end, " size: ", size);
  start = (start >= 0) ? start : std::max(0, (int)(start + size));
  end = (end >= 0) ? end : std::max(0, (int)(end + size));
  LOG_DEBUG("Updated start: ", start, " end: ", end);
  if (start >= size)
    return response;
  if (end >= size)
    end = size - 1;
  if (start > end)
    return response;
  for (int i = start; i < end + 1; i++) {
    response.push_back(element[i]);
  }

  return response;
}

int RedisStore::llen(const std::string &key) {
  LOG_INFO("LLEN key: ", key);
  std::shared_lock<std::shared_mutex> read_lock(store_lock);
  std::shared_ptr<ListValue> entry =
      std::dynamic_pointer_cast<ListValue>(store[key]);
  if (!entry) {
    return 0;
  }

  auto &vec = entry->elements;
  return vec.size();
}

std::optional<std::vector<std::string>> RedisStore::lpop(const std::string &key,
                                                         int ele_to_pop) {
  LOG_INFO("LPOP key: ", key, " pop_count: ", ele_to_pop);
  std::unique_lock<std::shared_mutex> update_lock(store_lock);
  auto it = store.find(key);
  if (it == store.end())
    return std::nullopt;

  std::shared_ptr<ListValue> entry =
      std::dynamic_pointer_cast<ListValue>(it->second);
  if (!entry) {
    LOG_DEBUG("LPOP key entry is empty: ", key);
    return std::nullopt;
  }

  auto &dq = entry->elements;
  if (dq.empty())
    return std::nullopt;

  std::vector<std::string> response;
  for (int i = 0; i < ele_to_pop; i++) {
    response.push_back(dq.front());
    dq.pop_front();
  }
  return response;
}

std::optional<std::string> RedisStore::blpop(const std::string &key,
                                             double timeout) {
  LOG_INFO("BLPOP key: ", key, " timeout: ", timeout);
  std::unique_lock<std::shared_mutex> write_lock(store_lock);

  auto it = store.find(key);
  if (it != store.end()) {
    std::shared_ptr<ListValue> entry =
        std::dynamic_pointer_cast<ListValue>(it->second);
    if (entry && !entry->elements.empty()) {
      std::string val = entry->elements.front();
      entry->elements.pop_front();
      return val;
    }
  }

  return std::nullopt;
}

int RedisStore::type(const std::string &key) {
  auto it = store.find(key);
  if (it == store.end())
    return -1;
  std::shared_ptr<RedisValue> val = it->second;
  if (val->type() == "string")
    return 1;
  if (val->type() == "stream")
    return 2;
  return -1;
}

std::string
RedisStore::xadd(const std::string &key, const std::string &id,
                 std::deque<std::pair<std::string, std::string>> &fields) {
  std::unique_lock<std::shared_mutex> write_lock(store_lock);
  std::shared_ptr<StreamValue> entry =
      std::dynamic_pointer_cast<StreamValue>(store[key]);
  if (!entry || entry->type() != "stream") {
    entry = std::make_shared<StreamValue>();
    store[key] = entry;
  }

  auto stream = entry->stream;
  if (stream.find(id) == stream.end())
    stream[id] = fields;

  return id;
}

// private functions

bool RedisStore::is_expired(const std::string &key) {
  auto it = expiry.find(key);
  if (it == expiry.end())
    return false;
  if (std::chrono::steady_clock::now() > it->second) {
    return true;
  }
  return false;
}

void RedisStore::cleanup_expired_key() {
  std::vector<std::string> to_remove;
  {
    std::shared_lock<std::shared_mutex> read_lock(store_lock);
    std::chrono::steady_clock::time_point now =
        std::chrono::steady_clock::now();
    for (const auto &[key, expiry_time] : expiry) {
      if (expiry_time > now)
        to_remove.push_back(key);
    }
  }
  if (to_remove.size() > 0) {
    LOG_DEBUG("Total Keys to remove: ", to_remove.size());
    {
      std::unique_lock<std::shared_mutex> update_lock(store_lock);
      for (const std::string &key : to_remove) {
        store.erase(key);
        expiry.erase(key);
      }
    }
  }
}

void RedisStore::cleanup_loop() {
  while (true) {
    std::this_thread::sleep_for(std::chrono::seconds(5));
    cleanup_expired_key();
  }
}
