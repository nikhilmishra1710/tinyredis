#include "redis_store.hpp"

RedisStore::RedisStore() : stop_cleaner(false) {
    cleaner_thread = std::thread(&RedisStore::cleaner_loop, this);
}

RedisStore::~RedisStore() {
    stop_cleaner = true;
    if (cleaner_thread.joinable())
        cleaner_thread.join();
}

bool RedisStore::is_expired(const std::string &key) {
    auto it = expiry.find(key);
    if (it == expiry.end()) return false;
    if (std::chrono::steady_clock::now() > it->second) {
        store.erase(key);
        expiry.erase(it);
        return true;
    }
    return false;
}

bool RedisStore::set(const std::string &key, const std::string &value,
                     std::chrono::milliseconds ttl) {
    std::unique_lock lock(store_mutex);

    StoreValue entry;
    entry.value = value;
    store[key] = std::move(entry);

    if (ttl.count() > 0)
        expiry[key] = std::chrono::steady_clock::now() + ttl;
    else
        expiry.erase(key);

    return true;
}

std::optional<std::string> RedisStore::get(const std::string &key) {
    std::shared_lock lock(store_mutex);

    if (is_expired(key))
        return std::nullopt;

    auto it = store.find(key);
    if (it == store.end()) return std::nullopt;

    if (std::holds_alternative<std::string>(it->second.value))
        return std::get<std::string>(it->second.value);
    return std::nullopt;
}

int RedisStore::rpush(const std::string &key, const std::vector<std::string> &values) {
    std::unique_lock lock(store_mutex);

    if (is_expired(key)) {
        store.erase(key);
        expiry.erase(key);
    }

    auto &entry = store[key];
    if (!std::holds_alternative<std::vector<std::string>>(entry.value))
        entry.value = std::vector<std::string>{};

    auto &vec = std::get<std::vector<std::string>>(entry.value);
    vec.insert(vec.end(), values.begin(), values.end());
    return vec.size();
}

int RedisStore::lpush(const std::string &key, const std::vector<std::string> &values) {
    std::unique_lock lock(store_mutex);

    if (is_expired(key)) {
        store.erase(key);
        expiry.erase(key);
    }

    auto &entry = store[key];
    if (!std::holds_alternative<std::vector<std::string>>(entry.value))
        entry.value = std::vector<std::string>{};

    auto &vec = std::get<std::vector<std::string>>(entry.value);
    vec.insert(vec.begin(), values.rbegin(), values.rend());
    return vec.size();
}

std::vector<std::string> RedisStore::lrange(const std::string &key, int start, int end) {
    std::shared_lock lock(store_mutex);

    if (is_expired(key)) return {};

    auto it = store.find(key);
    if (it == store.end()) return {};

    if (!std::holds_alternative<std::vector<std::string>>(it->second.value))
        return {};

    auto &vec = std::get<std::vector<std::string>>(it->second.value);

    start = (start >= 0) ? start : std::max(0, (int)(start + vec.size()));
    end = (end >= 0) ? end : std::max(0, (int)(end + vec.size()));

    if (start >= (int)vec.size()) return {};
    if (end >= (int)vec.size()) end = vec.size() - 1;
    if (start > end) return {};

    return std::vector<std::string>(vec.begin() + start, vec.begin() + end + 1);
}

void RedisStore::cleanup_expired_keys() {
    std::vector<std::string> to_remove;

    {
        std::shared_lock lock(store_mutex);
        auto now = std::chrono::steady_clock::now();
        for (auto &[key, expiry_time] : expiry)
            if (now > expiry_time)
                to_remove.push_back(key);
    }

    if (!to_remove.empty()) {
        std::unique_lock lock(store_mutex);
        for (auto &key : to_remove) {
            store.erase(key);
            expiry.erase(key);
        }
    }
}

void RedisStore::cleaner_loop() {
    while (!stop_cleaner) {
        std::this_thread::sleep_for(std::chrono::seconds(5));
        cleanup_expired_keys();
    }
}
