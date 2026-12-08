#include "gtest/gtest.h"
#include "redisPersistence.hpp"
#include "test_harness.hpp"
#include <vector>
#include <string>
#include <thread>
#include <chrono>
#include <filesystem>
#include <fstream>

class PersistenceIntegrationTest : public ::testing::Test {
protected:
    std::string test_dir_;
    
    void SetUp() override {
        char template_dir[] = "/tmp/redis-persist-test-XXXXXX";
        char* dir = mkdtemp(template_dir);
        test_dir_ = dir;
    }
    
    void TearDown() override {
        std::string cleanup = "rm -rf " + test_dir_;
        system(cleanup.c_str());
    }
    
    void write_rdb_fixture(const std::string& filename, const std::string& content) {
        std::ofstream f(test_dir_ + "/" + filename, std::ios::binary);
        f.write(content.c_str(), content.size());
    }
};

TEST_F(PersistenceIntegrationTest, LoadRDBOnStartup) {
    // Create RDB with test data
    std::string rdb_path = test_dir_ + "/data.rdb";
    {
        std::ofstream f(rdb_path, std::ios::binary);
        // REDIS header
        f.write("REDIS", 5);
        f.write("\x00\x00\x00\x09", 4);  // version 9
        // DB 0
        f.write("\xFE", 1);
        f.write("\x00", 1);
        f.write("\x03", 1);  // 3 entries
        f.write("\x00", 1);  // 0 expiry
        
        // Key1: "persist_key" -> "persist_value"
        f.write("\x00", 1);  // string
        f.write("\x0b", 1);  // len 11
        f.write("persist_key", 11);
        f.write("\x0d", 1);  // len 13
        f.write("persist_value", 13);
        
        // Key2: "counter" -> "42"
        f.write("\x00", 1);
        f.write("\x07", 1);
        f.write("counter", 7);
        f.write("\x02", 1);
        f.write("42", 2);
        
        // Key3: "empty" -> ""
        f.write("\x00", 1);
        f.write("\x05", 1);
        f.write("empty", 5);
        f.write("\x00", 1);
        
        f.write("\xFF", 1);
        f.write("\x00\x00\x00\x00\x00\x00\x00\x00", 8);
    }
    
    // Start server with this RDB
    int port = get_test_port();
    std::vector<std::string> args = {
        "--dir", test_dir_,
        "--dbfilename", "data.rdb"
    };
    
    auto server = std::make_unique<RedisServerFixedPort>(port, args);
    RespClient client("127.0.0.1", port);
    
    // Verify keys loaded
    std::string resp = client.send_array({"GET", "persist_key"});
    EXPECT_EQ(resp, "$13\r\npersist_value\r\n");
    
    resp = client.send_array({"GET", "counter"});
    EXPECT_EQ(resp, "$2\r\n42\r\n");
    
    resp = client.send_array({"GET", "empty"});
    EXPECT_EQ(resp, "$0\r\n\r\n");
}

TEST_F(PersistenceIntegrationTest, LoadRDBWithExpirySeconds) {
    std::string rdb_path = test_dir_ + "/data.rdb";
    {
        std::ofstream f(rdb_path, std::ios::binary);
        f.write("REDIS", 5);
        f.write("\x00\x00\x00\x09", 4);
        f.write("\xFE", 1);
        f.write("\x00", 1);
        f.write("\x01", 1);
        f.write("\x01", 1);  // 1 expiry
        
        // Key with expiry in future (1 hour)
        time_t expire_at = time(nullptr) + 3600;
        f.write("\xFD", 1);
        f.write(reinterpret_cast<char*>(&expire_at), 4);
        f.write("\x00", 1);
        f.write("\x0a", 1);
        f.write("expire_key", 10);
        f.write("\x0c", 1);
        f.write("expire_value", 12);
        
        f.write("\xFF", 1);
        f.write("\x00\x00\x00\x00\x00\x00\x00\x00", 8);
    }
    
    int port = get_test_port();
    std::vector<std::string> args = {
        "--dir", test_dir_,
        "--dbfilename", "data.rdb"
    };
    
    auto server = std::make_unique<RedisServerFixedPort>(port, args);
    RespClient client("127.0.0.1", port);
    
    // Key should be loaded with TTL
    std::string resp = client.send_array({"GET", "expire_key"});
    EXPECT_EQ(resp, "$12\r\nexpire_value\r\n");
    
    // TTL should be approximately 1 hour
    // We can't easily test exact TTL without TTL command
}

TEST_F(PersistenceIntegrationTest, LoadRDBWithExpiryMilliseconds) {
    std::string rdb_path = test_dir_ + "/data.rdb";
    {
        std::ofstream f(rdb_path, std::ios::binary);
        f.write("REDIS", 5);
        f.write("\x00\x00\x00\x09", 4);
        f.write("\xFE", 1);
        f.write("\x00", 1);
        f.write("\x01", 1);
        f.write("\x01", 1);
        
        // Key with expiry in future (30 seconds = 30000 ms)
        uint64_t expire_at_ms = (uint64_t)(time(nullptr) * 1000) + 30000;
        f.write("\xFC", 1);
        f.write(reinterpret_cast<char*>(&expire_at_ms), 8);
        f.write("\x00", 1);
        f.write("\x0d", 1);
        f.write("expire_ms_key", 13);
        f.write("\x0f", 1);
        f.write("expire_ms_value", 15);
        
        f.write("\xFF", 1);
        f.write("\x00\x00\x00\x00\x00\x00\x00\x00", 8);
    }
    
    int port = get_test_port();
    std::vector<std::string> args = {
        "--dir", test_dir_,
        "--dbfilename", "data.rdb"
    };
    
    auto server = std::make_unique<RedisServerFixedPort>(port, args);
    RespClient client("127.0.0.1", port);
    
    std::string resp = client.send_array({"GET", "expire_ms_key"});
    EXPECT_EQ(resp, "$15\r\nexpire_ms_value\r\n");
}

TEST_F(PersistenceIntegrationTest, ExpiredKeysNotLoaded) {
    std::string rdb_path = test_dir_ + "/data.rdb";
    {
        std::ofstream f(rdb_path, std::ios::binary);
        f.write("REDIS", 5);
        f.write("\x00\x00\x00\x09", 4);
        f.write("\xFE", 1);
        f.write("\x00", 1);
        f.write("\x01", 1);
        f.write("\x01", 1);
        
        // Key already expired (1 hour ago)
        time_t expire_at = time(nullptr) - 3600;
        f.write("\xFD", 1);
        f.write(reinterpret_cast<char*>(&expire_at), 4);
        f.write("\x00", 1);
        f.write("\x0b", 1);
        f.write("expired_key", 11);
        f.write("\x0c", 1);
        f.write("expired_value", 12);
        
        f.write("\xFF", 1);
        f.write("\x00\x00\x00\x00\x00\x00\x00\x00", 8);
    }
    
    int port = get_test_port();
    std::vector<std::string> args = {
        "--dir", test_dir_,
        "--dbfilename", "data.rdb"
    };
    
    auto server = std::make_unique<RedisServerFixedPort>(port, args);
    RespClient client("127.0.0.1", port);
    
    // Expired key should not be loaded
    std::string resp = client.send_array({"GET", "expired_key"});
    EXPECT_EQ(resp, "$-1\r\n");
}

TEST_F(PersistenceIntegrationTest, RDBWithMultipleDatabases) {
    std::string rdb_path = test_dir_ + "/data.rdb";
    {
        std::ofstream f(rdb_path, std::ios::binary);
        f.write("REDIS", 5);
        f.write("\x00\x00\x00\x09", 4);
        
        // DB 0
        f.write("\xFE", 1);
        f.write("\x00", 1);
        f.write("\x01", 1);
        f.write("\x00", 1);
        f.write("\x00", 1);
        f.write("\x06", 1);
        f.write("db0key", 6);
        f.write("\x08", 1);
        f.write("db0value", 8);
        
        // DB 1
        f.write("\xFE", 1);
        f.write("\x01", 1);
        f.write("\x01", 1);
        f.write("\x00", 1);
        f.write("\x00", 1);
        f.write("\x06", 1);
        f.write("db1key", 6);
        f.write("\x08", 1);
        f.write("db1value", 8);
        
        f.write("\xFF", 1);
        f.write("\x00\x00\x00\x00\x00\x00\x00\x00", 8);
    }
    
    int port = get_test_port();
    std::vector<std::string> args = {
        "--dir", test_dir_,
        "--dbfilename", "data.rdb"
    };
    
    auto server = std::make_unique<RedisServerFixedPort>(port, args);
    RespClient client("127.0.0.1", port);
    
    // Should load DB 0 (default)
    std::string resp = client.send_array({"GET", "db0key"});
    EXPECT_EQ(resp, "$8\r\ndb0value\r\n");
    
    // DB 1 keys not accessible (single DB implementation)
    resp = client.send_array({"GET", "db1key"});
    EXPECT_EQ(resp, "$-1\r\n");
}

TEST_F(PersistenceIntegrationTest, SaveWritesRdbFile) {
    int port = get_test_port();
    std::vector<std::string> args = {
        "--dir", test_dir_,
        "--dbfilename", "data.rdb"
    };

    auto server = std::make_unique<RedisServerFixedPort>(port, args);
    RespClient client("127.0.0.1", port);

    EXPECT_EQ(client.send_array({"SET", "persistent_key", "persistent_value"}), "+OK\r\n");
    EXPECT_EQ(client.send_array({"SET", "expiring_key", "expiring_value", "PX", "60000"}),
              "+OK\r\n");
    ASSERT_EQ(client.send_array({"SAVE"}), "+OK\r\n");

    RedisPersistence persist(test_dir_, "data.rdb");
    auto state = persist.loadDataset();
    ASSERT_EQ(state.size(), 2);

    for (const auto& [key, value, ttl] : state) {
        if (key == "persistent_key") {
            EXPECT_EQ(value, "persistent_value");
            EXPECT_EQ(ttl, -1);
        } else if (key == "expiring_key") {
            EXPECT_EQ(value, "expiring_value");
            EXPECT_GT(ttl, 0);
            EXPECT_LE(ttl, 60000);
        } else {
            FAIL() << "Unexpected key: " << key;
        }
    }
}

TEST_F(PersistenceIntegrationTest, BackgroundSaveWritesRdbFile) {
    int port = get_test_port();
    std::vector<std::string> args = {
        "--dir", test_dir_,
        "--dbfilename", "data.rdb"
    };

    auto server = std::make_unique<RedisServerFixedPort>(port, args);
    RespClient client("127.0.0.1", port);

    EXPECT_EQ(client.send_array({"SET", "background_key", "background_value"}), "+OK\r\n");
    ASSERT_EQ(client.send_array({"BGSAVE"}), "+Background saving started\r\n");

    RedisPersistence persist(test_dir_, "data.rdb");
    auto state = persist.loadDataset();
    for (int attempt = 0; attempt < 50 && state.empty(); ++attempt) {
        state = persist.loadDataset();
        if (state.empty()) {
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
    }

    ASSERT_EQ(state.size(), 1);
    EXPECT_EQ(std::get<0>(state[0]), "background_key");
    EXPECT_EQ(std::get<1>(state[0]), "background_value");
    EXPECT_EQ(std::get<2>(state[0]), -1);
}