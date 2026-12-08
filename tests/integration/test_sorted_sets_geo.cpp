#include "gtest/gtest.h"
#include "test_harness.hpp"
#include <vector>
#include <string>

class SortedSetsGeoTest : public ::testing::Test {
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

TEST_F(SortedSetsGeoTest, ZAddZRank) {
    client_->send_array({"ZADD", "zset", "1", "one"});
    client_->send_array({"ZADD", "zset", "2", "two"});
    client_->send_array({"ZADD", "zset", "3", "three"});
    
    std::string resp = client_->send_array({"ZRANK", "zset", "one"});
    EXPECT_EQ(resp, ":0\r\n");
    
    resp = client_->send_array({"ZRANK", "zset", "two"});
    EXPECT_EQ(resp, ":1\r\n");
    
    resp = client_->send_array({"ZRANK", "zset", "three"});
    EXPECT_EQ(resp, ":2\r\n");
    
    resp = client_->send_array({"ZRANK", "zset", "nonexistent"});
    EXPECT_EQ(resp, "$-1\r\n");
}

TEST_F(SortedSetsGeoTest, ZAddUpdate) {
    client_->send_array({"ZADD", "zset", "1", "one"});
    client_->send_array({"ZADD", "zset", "2", "one"});  // Update score
    
    std::string resp = client_->send_array({"ZRANK", "zset", "one"});
    EXPECT_EQ(resp, ":0\r\n");  // Still rank 0, but score updated
    
    resp = client_->send_array({"ZSCORE", "zset", "one"});
    EXPECT_TRUE(resp.find("2") != std::string::npos);
}

TEST_F(SortedSetsGeoTest, ZRange) {
    client_->send_array({"ZADD", "zset", "3", "c"});
    client_->send_array({"ZADD", "zset", "1", "a"});
    client_->send_array({"ZADD", "zset", "2", "b"});
    
    std::string resp = client_->send_array({"ZRANGE", "zset", "0", "-1"});
    EXPECT_TRUE(resp.find("*3") == 0);
    EXPECT_TRUE(resp.find("a") != std::string::npos);
    EXPECT_TRUE(resp.find("b") != std::string::npos);
    EXPECT_TRUE(resp.find("c") != std::string::npos);
}

TEST_F(SortedSetsGeoTest, ZRangeWithNegative) {
    client_->send_array({"ZADD", "zset", "1", "a"});
    client_->send_array({"ZADD", "zset", "2", "b"});
    client_->send_array({"ZADD", "zset", "3", "c"});
    client_->send_array({"ZADD", "zset", "4", "d"});
    
    std::string resp = client_->send_array({"ZRANGE", "zset", "-2", "-1"});
    EXPECT_TRUE(resp.find("*2") == 0);
    EXPECT_TRUE(resp.find("c") != std::string::npos);
    EXPECT_TRUE(resp.find("d") != std::string::npos);
}

TEST_F(SortedSetsGeoTest, ZCard) {
    std::string resp = client_->send_array({"ZCARD", "empty"});
    EXPECT_EQ(resp, ":0\r\n");
    
    client_->send_array({"ZADD", "zset", "1", "a"});
    client_->send_array({"ZADD", "zset", "2", "b"});
    
    resp = client_->send_array({"ZCARD", "zset"});
    EXPECT_EQ(resp, ":2\r\n");
}

TEST_F(SortedSetsGeoTest, ZScore) {
    client_->send_array({"ZADD", "zset", "1.5", "member"});
    
    std::string resp = client_->send_array({"ZSCORE", "zset", "member"});
    EXPECT_TRUE(resp.find("1.5") != std::string::npos);
    
    resp = client_->send_array({"ZSCORE", "zset", "nonexistent"});
    EXPECT_EQ(resp, "$-1\r\n");
}

TEST_F(SortedSetsGeoTest, ZRem) {
    client_->send_array({"ZADD", "zset", "1", "a"});
    client_->send_array({"ZADD", "zset", "2", "b"});
    
    std::string resp = client_->send_array({"ZREM", "zset", "a"});
    EXPECT_EQ(resp, ":1\r\n");
    
    resp = client_->send_array({"ZCARD", "zset"});
    EXPECT_EQ(resp, ":1\r\n");
    
    resp = client_->send_array({"ZREM", "zset", "nonexistent"});
    EXPECT_EQ(resp, ":0\r\n");
}

TEST_F(SortedSetsGeoTest, GeoAdd) {
    // Valid coordinates
    std::string resp = client_->send_array({"GEOADD", "geo", "-122.4194", "37.7749", "SF"});
    EXPECT_EQ(resp, ":1\r\n");
    
    resp = client_->send_array({"GEOADD", "geo", "-74.0060", "40.7128", "NYC"});
    EXPECT_EQ(resp, ":1\r\n");
    
    // Invalid latitude
    resp = client_->send_array({"GEOADD", "geo", "0", "90", "invalid"});
    EXPECT_TRUE(resp.find("-ERR") == 0);
    
    // Invalid longitude
    resp = client_->send_array({"GEOADD", "geo", "190", "0", "invalid"});
    EXPECT_TRUE(resp.find("-ERR") == 0);
}

TEST_F(SortedSetsGeoTest, GeoPos) {
    client_->send_array({"GEOADD", "geo", "-122.4194", "37.7749", "SF"});
    client_->send_array({"GEOADD", "geo", "-74.0060", "40.7128", "NYC"});
    
    std::string resp = client_->send_array({"GEOPOS", "geo", "SF", "NYC", "unknown"});
    EXPECT_TRUE(resp.find("*3") == 0);
    
    // Check SF coordinates
    EXPECT_TRUE(resp.find("-122") != std::string::npos);
    EXPECT_TRUE(resp.find("37.7") != std::string::npos);
    
    // Check NYC coordinates
    EXPECT_TRUE(resp.find("-74") != std::string::npos);
    EXPECT_TRUE(resp.find("40.7") != std::string::npos);
    
    // Unknown returns null
    EXPECT_TRUE(resp.find("*-1") != std::string::npos);
}

TEST_F(SortedSetsGeoTest, GeoDist) {
    client_->send_array({"GEOADD", "geo", "-122.4194", "37.7749", "SF"});
    client_->send_array({"GEOADD", "geo", "-74.0060", "40.7128", "NYC"});
    
    std::string resp = client_->send_array({"GEODIST", "geo", "SF", "NYC"});
    // Distance should be around 4130 km = 4,130,000 meters
    EXPECT_TRUE(resp.find("$") == 0);
    // Parse the number
    size_t dollar = resp.find('$');
    size_t crlf = resp.find("\r\n", dollar);
    long len = std::stol(resp.substr(dollar + 1, crlf - dollar - 1));
    std::string dist_str = resp.substr(crlf + 2, len);
    long dist = std::stol(dist_str);
    EXPECT_NEAR(dist, 4130000, 100000);  // Within 100km
}

TEST_F(SortedSetsGeoTest, GeoSearch) {
    client_->send_array({"GEOADD", "geo", "-122.4194", "37.7749", "SF"});
    client_->send_array({"GEOADD", "geo", "-122.0", "37.0", "NearSF"});
    client_->send_array({"GEOADD", "geo", "-74.0060", "40.7128", "NYC"});
    
    // Search near SF with 100km radius
    std::string resp = client_->send_array({"GEOSEARCH", "geo", "FROMLONLAT", "-122.4194", "37.7749", "BYRADIUS", "100000"});
    EXPECT_TRUE(resp.find("*") == 0);
    EXPECT_TRUE(resp.find("SF") != std::string::npos);
    EXPECT_TRUE(resp.find("NearSF") != std::string::npos);
    EXPECT_TRUE(resp.find("NYC") == std::string::npos);
}

TEST_F(SortedSetsGeoTest, GeoSearchUnits) {
    client_->send_array({"GEOADD", "geo", "-122.4194", "37.7749", "SF"});
    
    // Search with km
    std::string resp = client_->send_array({"GEOSEARCH", "geo", "FROMLONLAT", "-122.4194", "37.7749", "BYRADIUS", "100", "km"});
    EXPECT_TRUE(resp.find("SF") != std::string::npos);
    
    // Search with mi
    resp = client_->send_array({"GEOSEARCH", "geo", "FROMLONLAT", "-122.4194", "37.7749", "BYRADIUS", "62", "mi"});
    EXPECT_TRUE(resp.find("SF") != std::string::npos);
}