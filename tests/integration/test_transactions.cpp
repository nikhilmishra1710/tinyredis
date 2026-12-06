#include "gtest/gtest.h"
#include "test_harness.hpp"
#include <vector>
#include <string>

class TransactionsTest : public ::testing::Test {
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

TEST_F(TransactionsTest, MultiExec) {
    std::string resp = client_->send_array({"MULTI"});
    EXPECT_EQ(resp, "+OK\r\n");
    
    resp = client_->send_array({"SET", "key1", "value1"});
    EXPECT_EQ(resp, "+QUEUED\r\n");
    
    resp = client_->send_array({"SET", "key2", "value2"});
    EXPECT_EQ(resp, "+QUEUED\r\n");
    
    resp = client_->send_array({"INCR", "counter"});
    EXPECT_EQ(resp, "+QUEUED\r\n");
    
    resp = client_->send_array({"EXEC"});
    EXPECT_TRUE(resp.find("*3") == 0);  // 3 responses
    EXPECT_TRUE(resp.find("+OK") != std::string::npos);
    EXPECT_TRUE(resp.find("+OK") != std::string::npos);
    EXPECT_TRUE(resp.find(":1") != std::string::npos);
    
    // Verify keys were set
    resp = client_->send_array({"GET", "key1"});
    EXPECT_EQ(resp, "$6\r\nvalue1\r\n");
    
    resp = client_->send_array({"GET", "key2"});
    EXPECT_EQ(resp, "$6\r\nvalue2\r\n");
    
    resp = client_->send_array({"GET", "counter"});
    EXPECT_EQ(resp, "$1\r\n1\r\n");
}

TEST_F(TransactionsTest, Discard) {
    std::string resp = client_->send_array({"MULTI"});
    EXPECT_EQ(resp, "+OK\r\n");
    
    resp = client_->send_array({"SET", "key1", "value1"});
    EXPECT_EQ(resp, "+QUEUED\r\n");
    
    resp = client_->send_array({"DISCARD"});
    EXPECT_EQ(resp, "+OK\r\n");
    
    // Key should not be set
    resp = client_->send_array({"GET", "key1"});
    EXPECT_EQ(resp, "$-1\r\n");
}

TEST_F(TransactionsTest, ExecWithoutMulti) {
    std::string resp = client_->send_array({"EXEC"});
    EXPECT_TRUE(resp.find("-ERR") == 0);
    EXPECT_TRUE(resp.find("EXEC without MULTI") != std::string::npos);
}

TEST_F(TransactionsTest, DiscardWithoutMulti) {
    std::string resp = client_->send_array({"DISCARD"});
    EXPECT_TRUE(resp.find("-ERR") == 0);
    EXPECT_TRUE(resp.find("DISCARD without MULTI") != std::string::npos);
}

TEST_F(TransactionsTest, NestedMulti) {
    // Not standard Redis behavior, but test our implementation
    std::string resp = client_->send_array({"MULTI"});
    EXPECT_EQ(resp, "+OK\r\n");
    
    resp = client_->send_array({"MULTI"});
    // Should be queued
    EXPECT_EQ(resp, "+QUEUED\r\n");
    
    resp = client_->send_array({"EXEC"});
    // Should execute the outer transaction
    EXPECT_TRUE(resp.find("*1") == 0);
}

TEST_F(TransactionsTest, CommandErrorInTransaction) {
    client_->send_array({"SET", "str", "not_a_number"});
    
    std::string resp = client_->send_array({"MULTI"});
    EXPECT_EQ(resp, "+OK\r\n");
    
    // This will fail at EXEC time
    resp = client_->send_array({"INCR", "str"});
    EXPECT_EQ(resp, "+QUEUED\r\n");
    
    resp = client_->send_array({"SET", "key", "value"});
    EXPECT_EQ(resp, "+QUEUED\r\n");
    
    resp = client_->send_array({"EXEC"});
    // Should have error for INCR but OK for SET
    EXPECT_TRUE(resp.find("*2") == 0);
    EXPECT_TRUE(resp.find("-ERR") != std::string::npos);  // INCR error
    EXPECT_TRUE(resp.find("+OK") != std::string::npos);   // SET OK
}

TEST_F(TransactionsTest, EmptyTransaction) {
    std::string resp = client_->send_array({"MULTI"});
    EXPECT_EQ(resp, "+OK\r\n");
    
    resp = client_->send_array({"EXEC"});
    EXPECT_EQ(resp, "*0\r\n");
}