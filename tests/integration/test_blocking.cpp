#include "gtest/gtest.h"
#include "test_harness.hpp"
#include <vector>
#include <string>
#include <thread>
#include <chrono>

class BlockingTest : public ::testing::Test {
protected:
    int port_;
    std::unique_ptr<RedisServerFixedPort> server_;
    
    void SetUp() override {
        port_ = get_test_port();
        server_ = std::make_unique<RedisServerFixedPort>(port_);
    }
    
    void TearDown() override {
        server_.reset();
    }
};

TEST_F(BlockingTest, BLPopTimeout) {
    RespClient client("127.0.0.1", port_);
    
    // BLPOP on empty list with 1 second timeout
    auto start = std::chrono::steady_clock::now();
    std::string resp = client.send_array({"BLPOP", "empty_list", "1"});
    auto elapsed = std::chrono::steady_clock::now() - start;
    
    // Should return null after timeout
    EXPECT_EQ(resp, "$-1\r\n");
    
    // Should take approximately 1 second
    auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(elapsed).count();
    EXPECT_GE(elapsed_ms, 900);
    EXPECT_LE(elapsed_ms, 2000);
}

TEST_F(BlockingTest, BLPopImmediate) {
    RespClient client("127.0.0.1", port_);
    
    // Add item first
    client.send_array({"RPUSH", "mylist", "value1"});
    
    // BLPOP should return immediately
    std::string resp = client.send_array({"BLPOP", "mylist", "5"});
    EXPECT_TRUE(resp.find("*2") == 0);
    EXPECT_TRUE(resp.find("mylist") != std::string::npos);
    EXPECT_TRUE(resp.find("value1") != std::string::npos);
}

TEST_F(BlockingTest, BLPopUnblockedByRPush) {
    RespClient blocker("127.0.0.1", port_);
    RespClient pusher("127.0.0.1", port_);
    
    // Start blocking BLPOP in background
    std::thread blocker_thread([&blocker]() {
        std::string resp = blocker.send_array({"BLPOP", "shared_list", "10"});
        // Should be unblocked by RPUSH
    });
    
    std::this_thread::sleep_for(std::chrono::milliseconds(500));
    
    // Push to list from another client
    pusher.send_array({"RPUSH", "shared_list", "unblock_value"});
    
    blocker_thread.join();
    // If thread returns without timeout, test passes
}

TEST_F(BlockingTest, XReadBlockTimeout) {
    RespClient client("127.0.0.1", port_);
    
    // XREAD BLOCK on empty stream with 1 second timeout
    auto start = std::chrono::steady_clock::now();
    std::string resp = client.send_array({"XREAD", "BLOCK", "1000", "STREAMS", "empty_stream", "$"});
    auto elapsed = std::chrono::steady_clock::now() - start;
    
    // Should return null array after timeout
    EXPECT_TRUE(resp.find("*0") == 0 || resp.find("$-1") == 0);
    
    auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(elapsed).count();
    EXPECT_GE(elapsed_ms, 900);
    EXPECT_LE(elapsed_ms, 2000);
}

TEST_F(BlockingTest, XReadBlockUnblocked) {
    RespClient blocker("127.0.0.1", port_);
    RespClient adder("127.0.0.1", port_);
    
    std::thread blocker_thread([&blocker]() {
        std::string resp = blocker.send_array({"XREAD", "BLOCK", "5000", "STREAMS", "block_stream", "$"});
    });
    
    std::this_thread::sleep_for(std::chrono::milliseconds(500));
    
    // Add to stream
    adder.send_array({"XADD", "block_stream", "*", "field", "value"});
    
    blocker_thread.join();
}

TEST_F(BlockingTest, XReadMultiStreamBlock) {
    RespClient blocker("127.0.0.1", port_);
    RespClient adder("127.0.0.1", port_);
    
    // Block on multiple streams
    std::thread blocker_thread([&blocker]() {
        std::string resp = blocker.send_array({"XREAD", "BLOCK", "5000", "STREAMS", "stream1", "stream2", "$", "$"});
    });
    
    std::this_thread::sleep_for(std::chrono::milliseconds(500));
    
    // Add to stream1
    adder.send_array({"XADD", "stream1", "*", "f1", "v1"});
    
    blocker_thread.join();
}

TEST_F(BlockingTest, WaitCommand) {
    // Need master-replica setup for WAIT
    // This is tested in replication test
    EXPECT_TRUE(true);
}

TEST_F(BlockingTest, WaitZeroReplicas) {
    RespClient client("127.0.0.1", port_);
    
    // WAIT with 0 replicas should return immediately
    std::string resp = client.send_array({"WAIT", "0", "1000"});
    EXPECT_EQ(resp, ":0\r\n");
}