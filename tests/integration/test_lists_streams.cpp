#include "gtest/gtest.h"
#include "test_harness.hpp"
#include <vector>
#include <string>
#include <thread>
#include <chrono>

class ListsStreamsTest : public ::testing::Test {
protected:
    int port_;
    std::unique_ptr<RedisServerFixedPort> server_;
    std::unique_ptr<RespClient> client_;
    
    void SetUp() override {
        port_ = get_test_port();
        server_ = std::make_unique<RedisServerFixedPort>(port_);
        client_ = std::make_unique<RespClient>("127.0.0.1", port_);
    }
    
    void TearDown() override {
        client_.reset();
        server_.reset();
    }
};

TEST_F(ListsStreamsTest, RPushLRange) {
    client_->send_array({"RPUSH", "mylist", "a", "b", "c"});
    
    std::string resp = client_->send_array({"LRANGE", "mylist", "0", "-1"});
    EXPECT_TRUE(resp.find("*3") == 0);
    EXPECT_TRUE(resp.find("a") != std::string::npos);
    EXPECT_TRUE(resp.find("b") != std::string::npos);
    EXPECT_TRUE(resp.find("c") != std::string::npos);
}

TEST_F(ListsStreamsTest, LPushLRange) {
    client_->send_array({"LPUSH", "mylist", "a", "b", "c"});
    
    std::string resp = client_->send_array({"LRANGE", "mylist", "0", "-1"});
    EXPECT_TRUE(resp.find("*3") == 0);
    // LPUSH adds to front, so order is reversed
    EXPECT_TRUE(resp.find("c") != std::string::npos);
    EXPECT_TRUE(resp.find("b") != std::string::npos);
    EXPECT_TRUE(resp.find("a") != std::string::npos);
}

TEST_F(ListsStreamsTest, LLen) {
    client_->send_array({"RPUSH", "mylist", "a", "b", "c"});
    
    std::string resp = client_->send_array({"LLEN", "mylist"});
    EXPECT_EQ(resp, ":3\r\n");
}

TEST_F(ListsStreamsTest, LPop) {
    client_->send_array({"RPUSH", "mylist", "a", "b", "c"});
    
    std::string resp = client_->send_array({"LPOP", "mylist"});
    EXPECT_EQ(resp, "$1\r\na\r\n");
    
    resp = client_->send_array({"LPOP", "mylist", "2"});
    EXPECT_TRUE(resp.find("*2") == 0);
    EXPECT_TRUE(resp.find("b") != std::string::npos);
    EXPECT_TRUE(resp.find("c") != std::string::npos);
    
    resp = client_->send_array({"LPOP", "mylist"});
    EXPECT_EQ(resp, "$-1\r\n");
}

TEST_F(ListsStreamsTest, BLPopImmediate) {
    client_->send_array({"RPUSH", "blist", "value1"});
    
    std::string resp = client_->send_array({"BLPOP", "blist", "5"});
    EXPECT_TRUE(resp.find("*2") == 0);
    EXPECT_TRUE(resp.find("blist") != std::string::npos);
    EXPECT_TRUE(resp.find("value1") != std::string::npos);
}

TEST_F(ListsStreamsTest, BLPopTimeout) {
    // BLPOP on empty list with short timeout
    std::string resp = client_->send_array({"BLPOP", "empty_list", "1"});
    // Should return null after timeout
    EXPECT_EQ(resp, "$-1\r\n");
}

TEST_F(ListsStreamsTest, XAddAutoID) {
    std::string resp = client_->send_array({"XADD", "mystream", "*", "field1", "value1"});
    // Should return generated ID
    EXPECT_TRUE(resp.find("$") == 0);
    EXPECT_TRUE(resp.find("-") != std::string::npos);  // ms-seq format
}

TEST_F(ListsStreamsTest, XAddExplicitID) {
    std::string resp = client_->send_array({"XADD", "mystream", "1000-5", "field1", "value1"});
    EXPECT_EQ(resp, "$6\r\n1000-5\r\n");
}

TEST_F(ListsStreamsTest, XAddInvalidID) {
    std::string resp = client_->send_array({"XADD", "mystream", "0-0", "f", "v"});
    EXPECT_TRUE(resp.find("-ERR") == 0);
    EXPECT_TRUE(resp.find("greater than 0-0") != std::string::npos);
}

TEST_F(ListsStreamsTest, XAddIDTooSmall) {
    client_->send_array({"XADD", "mystream", "1000-5", "f1", "v1"});
    std::string resp = client_->send_array({"XADD", "mystream", "1000-3", "f2", "v2"});
    EXPECT_TRUE(resp.find("-ERR") == 0);
    EXPECT_TRUE(resp.find("equal or smaller") != std::string::npos);
}

TEST_F(ListsStreamsTest, XRange) {
    client_->send_array({"XADD", "mystream", "1000-1", "f", "v1"});
    client_->send_array({"XADD", "mystream", "2000-2", "f", "v2"});
    client_->send_array({"XADD", "mystream", "3000-3", "f", "v3"});
    
    std::string resp = client_->send_array({"XRANGE", "mystream", "-", "+"});
    EXPECT_TRUE(resp.find("*3") == 0);
    EXPECT_TRUE(resp.find("1000-1") != std::string::npos);
    EXPECT_TRUE(resp.find("2000-2") != std::string::npos);
    EXPECT_TRUE(resp.find("3000-3") != std::string::npos);
}

TEST_F(ListsStreamsTest, XRangePartial) {
    client_->send_array({"XADD", "mystream", "1000-1", "f", "v1"});
    client_->send_array({"XADD", "mystream", "2000-2", "f", "v2"});
    client_->send_array({"XADD", "mystream", "3000-3", "f", "v3"});
    
    std::string resp = client_->send_array({"XRANGE", "mystream", "1500-0", "2500-0"});
    EXPECT_TRUE(resp.find("*1") == 0);
    EXPECT_TRUE(resp.find("2000-2") != std::string::npos);
}

TEST_F(ListsStreamsTest, XRead) {
    client_->send_array({"XADD", "mystream", "1000-1", "f", "v1"});
    client_->send_array({"XADD", "mystream", "2000-2", "f", "v2"});
    
    std::string resp = client_->send_array({"XREAD", "STREAMS", "mystream", "0-0"});
    EXPECT_TRUE(resp.find("*1") == 0);
    EXPECT_TRUE(resp.find("1000-1") != std::string::npos);
    EXPECT_TRUE(resp.find("2000-2") != std::string::npos);
}

TEST_F(ListsStreamsTest, XReadWithID) {
    client_->send_array({"XADD", "mystream", "1000-1", "f", "v1"});
    client_->send_array({"XADD", "mystream", "2000-2", "f", "v2"});
    
    std::string resp = client_->send_array({"XREAD", "STREAMS", "mystream", "1000-1"});
    EXPECT_TRUE(resp.find("*1") == 0);
    EXPECT_TRUE(resp.find("1000-1") == std::string::npos);  // Should not include
    EXPECT_TRUE(resp.find("2000-2") != std::string::npos);
}

TEST_F(ListsStreamsTest, XReadLatest) {
    client_->send_array({"XADD", "mystream", "1000-1", "f", "v1"});
    client_->send_array({"XADD", "mystream", "2000-2", "f", "v2"});
    
    std::string resp = client_->send_array({"XREAD", "STREAMS", "mystream", "$"});
    // $ means latest, so should return empty (no new entries after latest)
    EXPECT_TRUE(resp.find("*0") == 0 || resp.find("$-1") == 0);
}

TEST_F(ListsStreamsTest, XReadBlock) {
    // Start a blocking XREAD in background thread
    std::thread blocker([this]() {
        RespClient blocking_client("127.0.0.1", port_);
        std::string resp = blocking_client.send_array({"XREAD", "BLOCK", "5000", "STREAMS", "block_stream", "$"});
        // Should block until we add data
    });
    
    std::this_thread::sleep_for(std::chrono::milliseconds(500));
    
    // Add data to unblock
    client_->send_array({"XADD", "block_stream", "*", "field", "value"});
    
    blocker.join();
    // If we get here without timeout, test passes
}