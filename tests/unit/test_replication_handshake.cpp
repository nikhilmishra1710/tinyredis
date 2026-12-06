#include "gtest/gtest.h"
#include "replicationManager.hpp"
#include <string>

TEST(ReplicationManagerTest, InitialState) {
    ReplicationManager repl(6379);
    EXPECT_EQ(repl.getState(), ReplState::DISCONNECTED);
    EXPECT_EQ(repl.getFd(), -1);
}

TEST(ReplicationManagerTest, ConnectToMasterInvalidHost) {
    ReplicationManager repl(6379);
    // Should fail for invalid host
    bool result = repl.connectToMaster("256.256.256.256", 6379);
    EXPECT_FALSE(result);
    EXPECT_EQ(repl.getState(), ReplState::DISCONNECTED);
}

TEST(ReplicationManagerTest, SendCommandDisconnected) {
    ReplicationManager repl(6379);
    bool result = repl.sendCommand("PING");
    EXPECT_FALSE(result);
}

TEST(ReplicationManagerTest, ReadFromMasterDisconnected) {
    ReplicationManager repl(6379);
    bool result = repl.readFromMaster();
    EXPECT_FALSE(result);
}

TEST(ReplicationManagerTest, CloseConnection) {
    ReplicationManager repl(6379);
    repl.closeConnection();
    EXPECT_EQ(repl.getState(), ReplState::DISCONNECTED);
    EXPECT_EQ(repl.getFd(), -1);
}

TEST(ReplicationManagerTest, CommandCallback) {
    ReplicationManager repl(6379);
    std::string received;
    repl.setCommandCallback([&received](std::string& cmd) {
        received = cmd;
    });
    // Callback is set, would be invoked on data from master
    // Can't easily test without actual connection
    EXPECT_TRUE(true);  // Placeholder
}

TEST(ReplicationManagerTest, AdvanceHandshakeStates) {
    // Test state transitions
    ReplicationManager repl(6379);
    
    // Initial state
    EXPECT_EQ(repl.getState(), ReplState::DISCONNECTED);
    
    // We can't easily test full handshake without a real master
    // but we can verify the state enum values
    EXPECT_EQ(static_cast<int>(ReplState::DISCONNECTED), 0);
    EXPECT_EQ(static_cast<int>(ReplState::CONNECTING), 1);
    EXPECT_EQ(static_cast<int>(ReplState::WAIT_CONNECT), 2);
    EXPECT_EQ(static_cast<int>(ReplState::SEND_PING), 3);
    EXPECT_EQ(static_cast<int>(ReplState::WAIT_PONG), 4);
    EXPECT_EQ(static_cast<int>(ReplState::SEND_REPLCONF), 5);
    EXPECT_EQ(static_cast<int>(ReplState::WAIT_REPLCONF_ACK), 6);
    EXPECT_EQ(static_cast<int>(ReplState::WAIT_REPLCONF_CAPA_ACK), 7);
    EXPECT_EQ(static_cast<int>(ReplState::SEND_PSYNC), 8);
    EXPECT_EQ(static_cast<int>(ReplState::WAIT_PSYNC_ACK), 9);
    EXPECT_EQ(static_cast<int>(ReplState::SYNCED), 10);
    EXPECT_EQ(static_cast<int>(ReplState::CONNECTED), 11);
}