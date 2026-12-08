#ifndef REDIS_STORE_H
#define REDIS_STORE_H

#include "redisValue.hpp"
#include <atomic>
#include <chrono>
#include <cstdint>
#include <deque>
#include <memory>
#include <optional>
#include <shared_mutex>
#include <string>
#include <thread>
#include <tuple>
#include <unordered_map>
#include <utility>
#include <vector>

class RedisStore {
  public:
    RedisStore();
    ~RedisStore();
    bool set(const std::string& key, const std::string& value, std::chrono::milliseconds ttl_ms);
    std::optional<std::string> get(const std::string& key);
    int rpush(const std::string& key, const std::vector<std::string>& value);
    int lpush(const std::string& key, const std::vector<std::string>& values);
    std::vector<std::string> lrange(const std::string& key, int start, int end);
    int llen(const std::string& key);
    std::optional<std::vector<std::string>> lpop(const std::string& key, int ele_to_pop);
    std::optional<std::string> blpop(const std::string& key, double timeout);
    int type(const std::string& key);
    std::pair<bool, std::string> xadd(const std::string& key, const std::string& id,
                                      std::deque<std::pair<std::string, std::string>>& fields);

    std::vector<
        std::pair<std::pair<uint64_t, uint64_t>, std::deque<std::pair<std::string, std::string>>>>
    xrange(const std::string& key, const std::string& start_val, const std::string& end_val);
    std::optional<std::string> xread(const std::vector<std::string> keys,
                                     const std::vector<std::string> ids);
    std::pair<bool, long long> incr(const std::string& key);
    std::vector<std::string> keys(const std::string& matcher);
    int zadd(const std::string& key, const double score, const std::string& member);
    int zrank(const std::string& key, const std::string& member);
    std::vector<std::string> zrange(const std::string& key, int start, int end);
    int zcard(const std::string& key);
    std::optional<double> zscore(const std::string& key, const std::string& member);
    int zrem(const std::string& key, const std::string& member);
    int geoadd(const std::string& key, double latitude, double longitude,
               const std::string& member);
    std::vector<std::pair<double, double>> geopos(const std::string& key,
                                                  const std::vector<std::string>& member);
    double geodist(const std::string& key, const std::string& place1, const std::string& place2);
    std::vector<std::string> geosearch(const std::string& key, double longitude, double latitude,
                                       double radius_m);

    std::pair<uint64_t, uint64_t> parse_xread_id(const std::string& key, const std::string& id);
    std::pair<uint64_t, uint64_t> get_max_xread_id(const std::string& key);
    std::vector<std::tuple<std::string, std::string, int64_t>> snapshot();

  private:
    std::unordered_map<std::string, std::shared_ptr<RedisValue>> store;
    std::unordered_map<std::string, std::chrono::steady_clock::time_point> expiry;

    mutable std::shared_mutex store_lock;

    std::atomic<bool> stop_cleaner;
    std::thread cleaner_thread;

    std::pair<std::optional<uint64_t>, std::optional<uint64_t>>
    parse_stream_id(const std::string& id);
    std::pair<uint64_t, uint64_t> parse_xrange_stream_id(const std::string& id);
    uint64_t now_ms();

    bool is_expired(const std::string& key);
    void cleanup_expired_key();
    void cleanup_loop();
};

#endif