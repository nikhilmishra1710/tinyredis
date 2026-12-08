#include "include/redisStore.hpp"
#include "include/geoHelper.hpp"
#include "include/logger_macro.hpp"
#include "include/redisValue.hpp"
#include "include/respParser.hpp"
#include <algorithm>
#include <chrono>
#include <cstdint>
#include <exception>
#include <iterator>
#include <memory>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <stdexcept>
#include <string>
#include <sys/types.h>
#include <thread>
#include <utility>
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

bool RedisStore::set(const std::string& key, const std::string& value,
                     std::chrono::milliseconds ttl_ms) {
    try {
        LOG_INFO("SET key: ", key, " value: ", value, " TTL: ", ttl_ms.count());
        std::unique_lock<std::shared_mutex> write_lock(store_lock);

        std::shared_ptr<StringValue> entity = std::make_shared<StringValue>(value);
        store[key] = entity;

        if (ttl_ms.count() > 0) {
            expiry[key] = std::chrono::steady_clock::now() + ttl_ms;
        } else {
            expiry.erase(key); // Delete expiry in case of overwritting without expiry param
        }

        return true;
    } catch (const std::exception& e) {
        LOG_ERROR("Error in set(): ", e.what());
        return false;
    }
}

std::optional<std::string> RedisStore::get(const std::string& key) {
    LOG_INFO("GET key: ", key);
    std::shared_lock<std::shared_mutex> read_lock(store_lock);
    auto it = store.find(key);
    if (it == store.end())
        return std::nullopt;

    if (!is_expired(key)) {
        auto& entry = it->second;
        if (entry->type() == "string") {
            std::shared_ptr<StringValue> ptr = std::dynamic_pointer_cast<StringValue>(entry);
            return ptr->data;
        } else {
            return std::nullopt;
        }
    } else {
        return std::nullopt;
    }
}

std::vector<std::tuple<std::string, std::string, int64_t>> RedisStore::snapshot() {
    std::vector<std::tuple<std::string, std::string, int64_t>> state;
    std::shared_lock<std::shared_mutex> read_lock(store_lock);
    auto now = std::chrono::steady_clock::now();

    for (const auto& [key, entity] : store) {
        if (is_expired(key)) {
            continue;
        }
        auto value = std::dynamic_pointer_cast<StringValue>(entity);
        if (!value) {
            continue;
        }

        int64_t ttl_ms = -1;
        auto expiry_it = expiry.find(key);
        if (expiry_it != expiry.end()) {
            ttl_ms = std::chrono::duration_cast<std::chrono::milliseconds>(expiry_it->second - now)
                         .count();
        }
        state.push_back({key, value->data, ttl_ms});
    }
    return state;
}

int RedisStore::rpush(const std::string& key, const std::vector<std::string>& values) {
    try {
        LOG_INFO("RPUSH key: ", key, " values: ", values.size());
        std::unique_lock<std::shared_mutex> write_lock(store_lock);
        std::shared_ptr<ListValue> entry = std::dynamic_pointer_cast<ListValue>(store[key]);
        // Convert to list if not already a list
        if (!entry || entry->type() != "list") {
            entry = std::make_shared<ListValue>();
            store[key] = entry;
        }

        auto& dq = entry->elements;
        for (const auto& v : values)
            dq.push_back(v);

        return dq.size();
    } catch (const std::exception& e) {
        LOG_ERROR("Error Occured in RPUSH: ", e.what());
        return -1;
    }
}

int RedisStore::lpush(const std::string& key, const std::vector<std::string>& values) {
    try {
        LOG_INFO("LPUSH key: ", key, " values: ", values.size());
        std::unique_lock<std::shared_mutex> write_lock(store_lock);
        std::shared_ptr<ListValue> entry = std::dynamic_pointer_cast<ListValue>(store[key]);
        // Convert to list if not already a list
        if (!entry || entry->type() != "list") {
            entry = std::make_shared<ListValue>();
            store[key] = entry;
        }

        auto& dq = entry->elements;
        for (auto it = values.begin(); it != values.end(); ++it) {
            dq.push_front(*it);
        }

        return dq.size();
    } catch (const std::exception& e) {
        std::cerr << "Error Occured in LPUSH: " << e.what() << std::endl;
        return -1;
    }
}

std::vector<std::string> RedisStore::lrange(const std::string& key, int start, int end) {
    LOG_INFO("LRANGE key: ", key, " start: ", start, " end: ", end);
    std::shared_lock<std::shared_mutex> write_lock(store_lock);
    std::shared_ptr<ListValue> entry = std::dynamic_pointer_cast<ListValue>(store[key]);
    std::vector<std::string> response;
    if (!entry) {
        return response;
    }

    std::deque<std::string>& element = entry->elements;
    size_t size = element.size();
    LOG_DEBUG("start: ", start, " end: ", end, " size: ", size);
    start = (start >= 0) ? start : std::max(0, (int) (start + size));
    end = (end >= 0) ? end : std::max(0, (int) (end + size));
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

int RedisStore::llen(const std::string& key) {
    LOG_INFO("LLEN key: ", key);
    std::shared_lock<std::shared_mutex> read_lock(store_lock);
    std::shared_ptr<ListValue> entry = std::dynamic_pointer_cast<ListValue>(store[key]);
    if (!entry) {
        return 0;
    }

    auto& vec = entry->elements;
    return vec.size();
}

std::optional<std::vector<std::string>> RedisStore::lpop(const std::string& key, int ele_to_pop) {
    LOG_INFO("LPOP key: ", key, " pop_count: ", ele_to_pop);
    std::unique_lock<std::shared_mutex> update_lock(store_lock);
    auto it = store.find(key);
    if (it == store.end())
        return std::nullopt;

    std::shared_ptr<ListValue> entry = std::dynamic_pointer_cast<ListValue>(it->second);
    if (!entry) {
        LOG_DEBUG("LPOP key entry is empty: ", key);
        return std::nullopt;
    }

    auto& dq = entry->elements;
    if (dq.empty())
        return std::nullopt;

    std::vector<std::string> response;
    for (int i = 0; i < ele_to_pop; i++) {
        response.push_back(dq.front());
        dq.pop_front();
    }
    return response;
}

std::optional<std::string> RedisStore::blpop(const std::string& key, double timeout) {
    LOG_INFO("BLPOP key: ", key, " timeout: ", timeout);
    std::unique_lock<std::shared_mutex> write_lock(store_lock);

    auto it = store.find(key);
    if (it != store.end()) {
        std::shared_ptr<ListValue> entry = std::dynamic_pointer_cast<ListValue>(it->second);
        if (entry && !entry->elements.empty()) {
            std::string val = entry->elements.front();
            entry->elements.pop_front();
            return val;
        }
    }

    return std::nullopt;
}

int RedisStore::type(const std::string& key) {
    auto it = store.find(key);
    if (it == store.end())
        return -1;
    std::shared_ptr<RedisValue> val = it->second;
    if (val->type() == "string")
        return 1;
    if (val->type() == "stream")
        return 2;
    if (val->type() == "list")
        return 3;
    if (val->type() == "zset")
        return 4;
    return -1;
}

std::pair<bool, std::string>
RedisStore::xadd(const std::string& key, const std::string& id,
                 std::deque<std::pair<std::string, std::string>>& fields) {
    std::unique_lock<std::shared_mutex> write_lock(store_lock);
    std::shared_ptr<StreamValue> entry = std::dynamic_pointer_cast<StreamValue>(store[key]);
    if (!entry || entry->type() != "stream") {
        entry = std::make_shared<StreamValue>();
        store[key] = entry;
    }
    std::pair<std::optional<uint64_t>, std::optional<uint64_t>> id_pair;
    try {
        id_pair = parse_stream_id(id);
    } catch (std::exception& e) {
        return {false, "Invalid stream id passed"};
    }
    if (id_pair.first.has_value() && id_pair.first == 0 && id_pair.second.has_value() &&
        id_pair.second == 0)
        return {false, "The ID specified in XADD must be greater than 0-0"};

    if (!id_pair.first.has_value()) {
        id_pair.first = now_ms();
    }

    auto& stream = entry->stream;
    if (stream.size() > 0) {
        auto last_entry = std::prev(stream.end());
        LOG_DEBUG("Reading max_entry");
        auto max_entry = last_entry->first;
        LOG_INFO("Max val entry: ", std::to_string(max_entry.first), " ",
                 std::to_string(max_entry.second));
        if (!id_pair.second.has_value()) {
            uint64_t max_seq = 0, ms = id_pair.first.value();
            bool error = false;
            if (max_entry.first == ms) {
                max_seq = max_entry.second + 1;
            } else if (ms < max_entry.first) {
                return {false, "The ID specified in XADD is equal or smaller than the "
                               "target stream top item"};
            }
            id_pair.second = max_seq;
        } else {
            if ((id_pair.first.value() < max_entry.first) ||
                (id_pair.first.value() == max_entry.first &&
                 id_pair.second.value() <= max_entry.second)) {
                return {false, "The ID specified in XADD is equal or smaller than the "
                               "target stream top item"};
            }
        }
    } else {
        if (!id_pair.second.has_value()) {
            id_pair.second = id_pair.first == 0 ? 1 : 0;
        }
    }

    // Both parts must have values now; build a key of the correct type and the
    // string id
    auto temp_key = std::make_pair(id_pair.first.value(), id_pair.second.value());
    stream[temp_key] = fields;
    return {true,
            std::string(std::to_string(temp_key.first) + "-" + std::to_string(temp_key.second))};
}

std::vector<
    std::pair<std::pair<uint64_t, uint64_t>, std::deque<std::pair<std::string, std::string>>>>
RedisStore::xrange(const std::string& key, const std::string& start_val,
                   const std::string& end_val) {
    std::shared_lock<std::shared_mutex> read_lock(store_lock);
    std::vector<
        std::pair<std::pair<uint64_t, uint64_t>, std::deque<std::pair<std::string, std::string>>>>
        response;
    std::pair<uint64_t, uint64_t> start = parse_xrange_stream_id(start_val);
    std::pair<uint64_t, uint64_t> end = parse_xrange_stream_id(end_val);
    LOG_DEBUG("start: ", std::to_string(start.first), " ", std::to_string(start.second),
              " end: ", std::to_string(end.first), " ", std::to_string(end.second));
    if ((start.first > end.first) || (start.first == end.first && start.second > end.second))
        return response;
    std::shared_ptr<StreamValue> entry = std::dynamic_pointer_cast<StreamValue>(store[key]);
    if (!entry || entry->type() != "stream") {
        throw std::runtime_error("Invalid key for XRANGE");
    }
    auto stream = entry->stream;
    for (auto it = stream.begin(); it != stream.end(); it++) {
        auto it_id = it->first;
        if (it_id.first < start.first ||
            (it_id.first == start.first && it_id.second < start.second)) {
            continue;
        }
        if (it_id.first > end.first || (it_id.first == end.first && it_id.second > end.second)) {
            break;
        }
        response.push_back(*it);
    }

    return response;
}

std::optional<std::string> RedisStore::xread(const std::vector<std::string> keys,
                                             const std::vector<std::string> ids) {
    std::vector<std::pair<std::string,
                          std::vector<std::pair<std::pair<uint64_t, uint64_t>,
                                                std::deque<std::pair<std::string, std::string>>>>>>
        response;
    for (int i = 0; i < keys.size(); i++) {
        const std::string& key = keys[i];
        LOG_INFO("key: ", key);
        if (store.find(key) == store.end())
            continue;
        std::shared_ptr<StreamValue> entry = std::dynamic_pointer_cast<StreamValue>(store[key]);
        if (!entry) {
            continue;
        }
        const std::string& id = ids[i];
        std::pair<uint64_t, uint64_t> id_pair = parse_xread_id(key, id);
        std::vector<std::pair<std::pair<uint64_t, uint64_t>,
                              std::deque<std::pair<std::string, std::string>>>>
            inner_response;
        LOG_INFO("key: ", key, " id: ", std::to_string(id_pair.first), " ",
                 std::to_string(id_pair.second));
        for (const auto& it : entry->stream) {
            if ((it.first.first < id_pair.first) ||
                ((it.first.first == id_pair.first) && (it.first.second <= id_pair.second)))
                continue;
            inner_response.push_back(it);
        }
        if (inner_response.size() > 0)
            response.push_back({key, inner_response});
    }
    if (response.size() > 0) {
        std::string response_str = RESPParser::xread(response);

        return response_str;
    }
    return std::nullopt;
}

std::pair<bool, long long> RedisStore::incr(const std::string& key) {
    std::unique_lock<std::shared_mutex> write_lock(store_lock);
    if (store.find(key) == store.end()) {
        store[key] = std::make_shared<StringValue>("1");
        return {true, 1};
    }

    try {
        std::shared_ptr<StringValue> entry = std::dynamic_pointer_cast<StringValue>(store[key]);
        if (!entry)
            throw std::runtime_error("Not a int type value");
        long long num = std::stoll(entry->data);
        num++;
        entry->data = std::to_string(num);
        return {true, num};
    } catch (...) {
        return {false, -1};
    }
}

std::vector<std::string> RedisStore::keys(const std::string& matcher) {
    std::shared_lock<std::shared_mutex> read_lock(store_lock);

    std::vector<std::string> resp;
    if (matcher == "*") {
        for (const auto& [key, val] : store) {
            resp.push_back(key);
        }
    }

    return resp;
}

int RedisStore::zadd(const std::string& key, const double score, const std::string& member) {
    std::unique_lock<std::shared_mutex> write_lock(store_lock);
    LOG_INFO("ZADD key: ", key, " score: ", score, " member: ", member);
    try {
        std::shared_ptr<SortedSetValue> entry =
            std::dynamic_pointer_cast<SortedSetValue>(store[key]);
        if (!entry) {
            entry = std::make_shared<SortedSetValue>();
            store[key] = entry;
        }

        if (entry->members_score.find(member) != entry->members_score.end()) {
            double old_score = entry->members_score[member];
            entry->members_score[member] = score;
            entry->score_members[old_score].erase(member);
            entry->score_members[score].insert(member);
            return 0;
        }

        entry->members_score[member] = score;
        entry->score_members[score].insert(member);

        return 1;
    } catch (...) {
        return -1;
    }
}

int RedisStore::zrank(const std::string& key, const std::string& member) {
    std::shared_lock<std::shared_mutex> read_lock(store_lock);

    std::shared_ptr<SortedSetValue> entry = std::dynamic_pointer_cast<SortedSetValue>(store[key]);
    if (!entry) {
        return -1;
    }

    if (entry->members_score.find(member) == entry->members_score.end())
        return -1;
    double score = entry->members_score[member];
    int rank = 0;

    for (const auto& [scr, member_set] : entry->score_members) {
        if (scr != score) {
            rank += member_set.size();
        } else {
            for (const auto& mem : member_set) {
                if (mem != member) {
                    rank++;
                }
                return rank;
            }
        }
    }

    return rank;
}

std::vector<std::string> RedisStore::zrange(const std::string& key, int start, int end) {
    std::shared_lock<std::shared_mutex> read_lock(store_lock);

    std::shared_ptr<SortedSetValue> entry = std::dynamic_pointer_cast<SortedSetValue>(store[key]);
    std::vector<std::string> members_vector;
    if (!entry) {
        return members_vector;
    }
    for (const auto& [score, mem_set] : entry->score_members) {
        for (const auto& mem : mem_set) {
            members_vector.push_back(mem);
        }
    }
    int size = members_vector.size();

    if (start < 0) {
        start = size + start;
        if (start < 0)
            start = 0;
    }
    if (end < 0)
        end = size + end;
    if (end >= size)
        end = size - 1;

    if (start > end)
        return {};
    return {members_vector.begin() + start, members_vector.begin() + end + 1};
}

int RedisStore::zcard(const std::string& key) {
    std::shared_lock<std::shared_mutex> read_lock(store_lock);

    std::shared_ptr<SortedSetValue> entry = std::dynamic_pointer_cast<SortedSetValue>(store[key]);
    if (!entry)
        return 0;

    return entry->members_score.size();
}

std::optional<double> RedisStore::zscore(const std::string& key, const std::string& member) {
    std::shared_lock<std::shared_mutex> read_lock(store_lock);

    auto it = store.find(key);
    if (it == store.end())
        return std::nullopt;

    std::shared_ptr<SortedSetValue> entry = std::dynamic_pointer_cast<SortedSetValue>(it->second);
    if (!entry)
        return std::nullopt;

    auto member_it = entry->members_score.find(member);
    if (member_it == entry->members_score.end())
        return std::nullopt;

    return member_it->second;
}

int RedisStore::zrem(const std::string& key, const std::string& member) {
    std::unique_lock<std::shared_mutex> write_lock(store_lock);
    try {
        std::shared_ptr<SortedSetValue> entry =
            std::dynamic_pointer_cast<SortedSetValue>(store[key]);
        if (!entry) {
            return -1;
        }

        if (entry->members_score.find(member) != entry->members_score.end()) {
            double old_score = entry->members_score[member];
            entry->members_score.erase(member);
            entry->score_members[old_score].erase(member);
            if (entry->score_members[old_score].size() == 0) {
                entry->score_members.erase(old_score);
            }

            return 1;
        }

        return 0;
    } catch (...) {
        return -1;
    }
}

int RedisStore::geoadd(const std::string& key, double longitude, double latitude,
                       const std::string& member) {
    try {
        if (latitude < GeoHelper::MIN_LATITUDE || latitude > GeoHelper::MAX_LATITUDE ||
            longitude < GeoHelper::MIN_LONGITUDE || longitude > GeoHelper::MAX_LONGITUDE) {
            return -2;
        }

        double score = GeoHelper::encode(latitude, longitude);
        int val = zadd(key, score, member);

        return val;
    } catch (...) {
        return -1;
    }
}

std::vector<std::pair<double, double>> RedisStore::geopos(const std::string& key,
                                                          const std::vector<std::string>& members) {
    std::vector<std::pair<double, double>> response;
    for (const auto& member : members) {
        auto score = zscore(key, member);
        if (score.has_value() && static_cast<uint64_t>(score.value()) == score.value()) {
            std::pair<double, double> coords =
                GeoHelper::decode(static_cast<uint64_t>(score.value()));
            response.push_back(coords);
        } else {
            response.push_back({360, 360});
        }
    }

    return response;
}

double RedisStore::geodist(const std::string& key, const std::string& place1,
                           const std::string& place2) {
    std::vector<std::pair<double, double>> coords = geopos(key, {place1, place2});
    double distance = GeoHelper::HaversineDistance(coords[0], coords[1]);

    return distance;
}

std::vector<std::string> RedisStore::geosearch(const std::string& key, double longitude,
                                               double latitude, double radius_m) {
    std::vector<std::string> response;

    std::shared_ptr<SortedSetValue> entry = std::dynamic_pointer_cast<SortedSetValue>(store[key]);
    if (!entry)
        return response;

    std::vector<std::string> places;
    for (const auto& [place, score] : entry->members_score) {
        places.push_back(place);
    }

    std::vector<std::pair<double, double>> coords = geopos(key, places);

    for (int i = 0; i < coords.size(); i++) {
        auto distance = GeoHelper::HaversineDistance(coords[i], {longitude, latitude});
        if (distance <= radius_m) {
            response.push_back(places[i]);
        }
    }

    return response;
}

std::pair<uint64_t, uint64_t> RedisStore::get_max_xread_id(const std::string& key) {
    if (store.find(key) == store.end())
        return {0, 0};

    std::shared_ptr<StreamValue> entry = std::dynamic_pointer_cast<StreamValue>(store[key]);
    if (!entry) {
        return {0, 0};
    }

    auto last_pair = std::prev(entry->stream.end())->first;

    return last_pair;
}

// private functions

uint64_t RedisStore::now_ms() {
    auto now = std::chrono::system_clock::now();
    return std::chrono::duration_cast<std::chrono::milliseconds>(now.time_since_epoch()).count();
}

std::pair<std::optional<uint64_t>, std::optional<uint64_t>>
RedisStore::parse_stream_id(const std::string& id) {
    if (id == "*") {
        // Auto-generate both ms and seq
        return {std::nullopt, std::nullopt};
    }

    size_t dash_pos = id.find('-');
    if (dash_pos == std::string::npos)
        throw std::runtime_error("Invalid stream ID format (missing '-')");

    std::string ms_part = id.substr(0, dash_pos);
    std::string seq_part = id.substr(dash_pos + 1);

    std::optional<uint64_t> ms, seq;

    // Parse milliseconds part
    if (ms_part == "*")
        ms = std::nullopt;
    else
        ms = std::stoull(ms_part);

    // Parse sequence part
    if (seq_part == "*")
        seq = std::nullopt;
    else
        seq = std::stoull(seq_part);

    return {ms, seq};
}

std::pair<uint64_t, uint64_t> RedisStore::parse_xrange_stream_id(const std::string& id) {
    std::pair<uint64_t, uint64_t> curr;
    if (id == "-") {
        curr = {0, 1};
    } else if (id == "+") {
        curr = {UINT64_MAX, UINT64_MAX};
    } else {
        size_t dash = id.find("-");
        if (dash == std::string::npos) {
            curr.first = std::stoull(id);
            curr.second = 0;
        } else {
            curr.first = std::stoull(id.substr(0, dash));
            curr.second = std::stoull(id.substr(dash + 1));
        }
    }

    return curr;
}

std::pair<uint64_t, uint64_t> RedisStore::parse_xread_id(const std::string& key,
                                                         const std::string& id) {
    if (id == "$") {
        return get_max_xread_id(key);
    } else {
        size_t dash_pos = id.find('-');
        if (dash_pos == std::string::npos)
            throw std::runtime_error("Invalid stream ID format (missing '-')");

        std::string ms_part = id.substr(0, dash_pos);
        std::string seq_part = id.substr(dash_pos + 1);

        return {std::stoull(ms_part), std::stoull(seq_part)};
    }
}

bool RedisStore::is_expired(const std::string& key) {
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
        std::chrono::steady_clock::time_point now = std::chrono::steady_clock::now();
        for (const auto& [key, expiry_time] : expiry) {
            if (expiry_time <= now)
                to_remove.push_back(key);
        }
    }
    if (to_remove.size() > 0) {
        LOG_DEBUG("Total Keys to remove: ", to_remove.size());
        {
            std::unique_lock<std::shared_mutex> update_lock(store_lock);
            for (const std::string& key : to_remove) {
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
