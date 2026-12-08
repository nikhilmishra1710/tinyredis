#include "test_harness.hpp"
#include "gtest/gtest.h"
#include <string>
#include <vector>

class BasicCommandsTest : public ::testing::Test {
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

TEST_F(BasicCommandsTest, Ping) {
    std::string resp = client_->send("*1\r\n$4\r\nPING\r\n");
    EXPECT_EQ(resp, "+PONG\r\n");
}

TEST_F(BasicCommandsTest, PingWithArg) {
    std::string resp = client_->send_array({"PING", "hello"});
    EXPECT_EQ(resp, "$5\r\nhello\r\n");
}

TEST_F(BasicCommandsTest, Echo) {
    std::string resp = client_->send_array({"ECHO", "hello world"});
    EXPECT_EQ(resp, "$11\r\nhello world\r\n");
}

TEST_F(BasicCommandsTest, SetGet) {
    std::string resp = client_->send_array({"SET", "mykey", "myvalue"});
    EXPECT_EQ(resp, "+OK\r\n");

    resp = client_->send_array({"GET", "mykey"});
    EXPECT_EQ(resp, "$7\r\nmyvalue\r\n");
}

TEST_F(BasicCommandsTest, SetWithEX) {
    std::string resp = client_->send_array({"SET", "exkey", "exvalue", "EX", "10"});
    EXPECT_EQ(resp, "+OK\r\n");

    resp = client_->send_array({"GET", "exkey"});
    EXPECT_EQ(resp, "$7\r\nexvalue\r\n");
}

TEST_F(BasicCommandsTest, SetWithPX) {
    std::string resp = client_->send_array({"SET", "pxkey", "pxvalue", "PX", "5000"});
    EXPECT_EQ(resp, "+OK\r\n");

    resp = client_->send_array({"GET", "pxkey"});
    EXPECT_EQ(resp, "$7\r\npxvalue\r\n");
}

TEST_F(BasicCommandsTest, GetNonExistent) {
    std::string resp = client_->send_array({"GET", "nonexistent"});
    EXPECT_EQ(resp, "$-1\r\n");
}

TEST_F(BasicCommandsTest, Incr) {
    std::string resp = client_->send_array({"INCR", "counter"});
    EXPECT_EQ(resp, ":1\r\n");

    resp = client_->send_array({"INCR", "counter"});
    EXPECT_EQ(resp, ":2\r\n");

    resp = client_->send_array({"INCR", "counter"});
    EXPECT_EQ(resp, ":3\r\n");
}

TEST_F(BasicCommandsTest, IncrNonInteger) {
    client_->send_array({"SET", "str", "not_a_number"});
    std::string resp = client_->send_array({"INCR", "str"});
    EXPECT_TRUE(resp.find("-ERR") == 0);
}

TEST_F(BasicCommandsTest, Type) {
    client_->send_array({"SET", "strkey", "value"});
    client_->send_array({"RPUSH", "listkey", "a", "b"});

    std::string resp = client_->send_array({"TYPE", "strkey"});
    EXPECT_EQ(resp, "+string\r\n");

    resp = client_->send_array({"TYPE", "listkey"});
    EXPECT_EQ(resp, "+list\r\n");

    resp = client_->send_array({"TYPE", "nonexistent"});
    EXPECT_EQ(resp, "+none\r\n");
}

TEST_F(BasicCommandsTest, ConfigGet) {
    std::string resp = client_->send_array({"CONFIG", "GET", "dir"});
    EXPECT_TRUE(resp.find("dir") != std::string::npos);

    resp = client_->send_array({"CONFIG", "GET", "dbfilename"});
    EXPECT_TRUE(resp.find("dbfilename") != std::string::npos);
}

TEST_F(BasicCommandsTest, Keys) {
    client_->send_array({"SET", "key1", "v1"});
    client_->send_array({"SET", "key2", "v2"});
    client_->send_array({"RPUSH", "list1", "a"});

    std::string resp = client_->send_array({"KEYS", "*"});
    // Should return array with 3 elements
    EXPECT_TRUE(resp.find("*3") == 0);
    EXPECT_TRUE(resp.find("key1") != std::string::npos);
    EXPECT_TRUE(resp.find("key2") != std::string::npos);
    EXPECT_TRUE(resp.find("list1") != std::string::npos);
}

TEST_F(BasicCommandsTest, Pipeline) {
    std::vector<std::vector<std::string>> cmds = {{"PING"},
                                                  {"SET", "pkey1", "v1"},
                                                  {"SET", "pkey2", "v2"},
                                                  {"GET", "pkey1"},
                                                  {"GET", "pkey2"}};

    auto responses = client_->send_pipeline(cmds);
    ASSERT_EQ(responses.size(), 5);
    EXPECT_EQ(responses[0], "+PONG\r\n");
    EXPECT_EQ(responses[1], "+OK\r\n");
    EXPECT_EQ(responses[2], "+OK\r\n");
    EXPECT_EQ(responses[3], "$2\r\nv1\r\n");
    EXPECT_EQ(responses[4], "$2\r\nv2\r\n");
}