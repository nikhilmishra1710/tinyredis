#include "gtest/gtest.h"
#include "test_harness.hpp"
#include <vector>
#include <string>
#include <thread>
#include <chrono>

class PubSubTest : public ::testing::Test {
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

TEST_F(PubSubTest, SubscribePublish) {
    RespClient subscriber("127.0.0.1", port_);
    RespClient publisher("127.0.0.1", port_);
    
    // Subscribe to channel
    std::string resp = subscriber.send_array({"SUBSCRIBE", "channel1"});
    EXPECT_TRUE(resp.find("*3") == 0);
    EXPECT_TRUE(resp.find("subscribe") != std::string::npos);
    EXPECT_TRUE(resp.find("channel1") != std::string::npos);
    EXPECT_TRUE(resp.find(":1") != std::string::npos);  // 1 subscription
    
    // Publish to channel
    resp = publisher.send_array({"PUBLISH", "channel1", "hello"});
    EXPECT_EQ(resp, ":1\r\n");  // 1 subscriber
    
    // Subscriber should receive message
    resp = subscriber.send("");  // Read next response
    EXPECT_TRUE(resp.find("*3") == 0);
    EXPECT_TRUE(resp.find("message") != std::string::npos);
    EXPECT_TRUE(resp.find("channel1") != std::string::npos);
    EXPECT_TRUE(resp.find("hello") != std::string::npos);
}

TEST_F(PubSubTest, MultipleSubscribers) {
    RespClient sub1("127.0.0.1", port_);
    RespClient sub2("127.0.0.1", port_);
    RespClient publisher("127.0.0.1", port_);
    
    sub1.send_array({"SUBSCRIBE", "channel1"});
    sub2.send_array({"SUBSCRIBE", "channel1"});
    
    std::string resp = publisher.send_array({"PUBLISH", "channel1", "msg"});
    EXPECT_EQ(resp, ":2\r\n");  // 2 subscribers
    
    // Both should receive
    resp = sub1.send("");
    EXPECT_TRUE(resp.find("message") != std::string::npos);
    
    resp = sub2.send("");
    EXPECT_TRUE(resp.find("message") != std::string::npos);
}

TEST_F(PubSubTest, Unsubscribe) {
    RespClient subscriber("127.0.0.1", port_);
    RespClient publisher("127.0.0.1", port_);
    
    subscriber.send_array({"SUBSCRIBE", "channel1"});
    subscriber.send_array({"SUBSCRIBE", "channel2"});
    
    std::string resp = subscriber.send_array({"UNSUBSCRIBE", "channel1"});
    EXPECT_TRUE(resp.find("*3") == 0);
    EXPECT_TRUE(resp.find("unsubscribe") != std::string::npos);
    EXPECT_TRUE(resp.find("channel1") != std::string::npos);
    EXPECT_TRUE(resp.find(":1") != std::string::npos);  // 1 remaining
    
    // Publish to unsubscribed channel - should not receive
    publisher.send_array({"PUBLISH", "channel1", "msg"});
    
    // Should still receive on channel2
    publisher.send_array({"PUBLISH", "channel2", "msg2"});
    resp = subscriber.send("");
    EXPECT_TRUE(resp.find("msg2") != std::string::npos);
}

TEST_F(PubSubTest, PublishNoSubscribers) {
    RespClient publisher("127.0.0.1", port_);
    
    std::string resp = publisher.send_array({"PUBLISH", "empty_channel", "msg"});
    EXPECT_EQ(resp, ":0\r\n");  // 0 subscribers
}

TEST_F(PubSubTest, SubscribeMultipleChannels) {
    RespClient subscriber("127.0.0.1", port_);
    
    subscriber.send_array({"SUBSCRIBE", "ch1"});
    subscriber.send_array({"SUBSCRIBE", "ch2"});
    subscriber.send_array({"SUBSCRIBE", "ch3"});
    
    // Subscribe count should be 3
    RespClient publisher("127.0.0.1", port_);
    publisher.send_array({"PUBLISH", "ch2", "msg"});
    
    std::string resp = subscriber.send("");
    EXPECT_TRUE(resp.find("ch2") != std::string::npos);
    EXPECT_TRUE(resp.find("msg") != std::string::npos);
}

TEST_F(PubSubTest, PingInSubscribedMode) {
    RespClient subscriber("127.0.0.1", port_);
    
    subscriber.send_array({"SUBSCRIBE", "channel1"});
    
    // PING in subscribed mode returns different format
    std::string resp = subscriber.send_array({"PING"});
    EXPECT_TRUE(resp.find("*2") == 0);
    EXPECT_TRUE(resp.find("pong") != std::string::npos);
}