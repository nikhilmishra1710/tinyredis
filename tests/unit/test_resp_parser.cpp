#include "respParser.hpp"
#include "gtest/gtest.h"
#include <string>
#include <vector>

TEST(RespParserTest, SimpleString) {
    std::string result = RESPParser::simple_string("OK");
    EXPECT_EQ(result, "+OK\r\n");
}

TEST(RespParserTest, ErrorString) {
    std::string result = RESPParser::error_string("ERR something wrong");
    EXPECT_EQ(result, "-ERR ERR something wrong\r\n");
}

TEST(RespParserTest, Integer) {
    std::string result = RESPParser::number(42);
    EXPECT_EQ(result, ":42\r\n");

    result = RESPParser::number(-1);
    EXPECT_EQ(result, ":-1\r\n");
}

TEST(RespParserTest, BulkString) {
    std::string result = RESPParser::bulk_string("hello");
    EXPECT_EQ(result, "$5\r\nhello\r\n");

    result = RESPParser::bulk_string("");
    EXPECT_EQ(result, "$0\r\n\r\n");
}

TEST(RespParserTest, NullBulkString) {
    std::string result = RESPParser::null_string();
    EXPECT_EQ(result, "$-1\r\n");
}

TEST(RespParserTest, NullArray) {
    std::string result = RESPParser::null_array();
    EXPECT_EQ(result, "*-1\r\n");
}

TEST(RespParserTest, Array) {
    std::vector<std::string> elements = {"hello", "world"};
    std::string result = RESPParser::array(elements);
    EXPECT_EQ(result, "*2\r\n$5\r\nhello\r\n$5\r\nworld\r\n");

    elements = {};
    result = RESPParser::array(elements);
    EXPECT_EQ(result, "*0\r\n");
}

TEST(RespParserTest, ParseSimpleString) {
    std::string input = "+OK\r\n";
    auto result = RESPParser::parse_resp(input);
    ASSERT_EQ(result.size(), 1);
    EXPECT_EQ(result[0], "OK");
}

TEST(RespParserTest, ParseErrorString) {
    std::string input = "-ERR something wrong\r\n";
    auto result = RESPParser::parse_resp(input);
    ASSERT_EQ(result.size(), 1);
    EXPECT_EQ(result[0], "ERR something wrong");
}

TEST(RespParserTest, ParseInteger) {
    std::string input = ":42\r\n";
    auto result = RESPParser::parse_resp(input);
    ASSERT_EQ(result.size(), 1);
    EXPECT_EQ(result[0], "42");
}

TEST(RespParserTest, ParseBulkString) {
    std::string input = "$5\r\nhello\r\n";
    auto result = RESPParser::parse_resp(input);
    ASSERT_EQ(result.size(), 1);
    EXPECT_EQ(result[0], "hello");
}

TEST(RespParserTest, ParseNullBulkString) {
    std::string input = "$-1\r\n";
    auto result = RESPParser::parse_resp(input);
    ASSERT_EQ(result.size(), 1);
    EXPECT_EQ(result[0], ""); // Null bulk string returns empty
}

TEST(RespParserTest, ParseArray) {
    std::string input = "*2\r\n$5\r\nhello\r\n$5\r\nworld\r\n";
    auto result = RESPParser::parse_resp(input);
    ASSERT_EQ(result.size(), 2);
    EXPECT_EQ(result[0], "hello");
    EXPECT_EQ(result[1], "world");
}

TEST(RespParserTest, ParseNestedArray) {
    std::string input = "*2\r\n*2\r\n$3\r\nfoo\r\n$3\r\nbar\r\n$5\r\nhello\r\n";
    auto result = RESPParser::parse_resp(input);
    // Our parser handles nested arrays - flattens them
    // Outer array has 2 elements: inner array (2 elements) + bulk string
    // Results in: "foo", "bar", "hello"
    ASSERT_EQ(result.size(), 3);
    EXPECT_EQ(result[0], "foo");
    EXPECT_EQ(result[1], "bar");
    EXPECT_EQ(result[2], "hello");
}

TEST(RespParserTest, ParseMultiResp) {
    std::string input = "*2\r\n$4\r\nPING\r\n$4\r\nPONG\r\n*2\r\n$3\r\nSET\r\n$3\r\nkey\r\n";
    auto result = RESPParser::parse_multi_resp(input);
    ASSERT_EQ(result.size(), 2);
    EXPECT_EQ(result[0].size(), 2);
    EXPECT_EQ(result[0][0], "PING");
    EXPECT_EQ(result[0][1], "PONG");
    EXPECT_EQ(result[1].size(), 2);
    EXPECT_EQ(result[1][0], "SET");
    EXPECT_EQ(result[1][1], "key");
}

TEST(RespParserTest, Stream) {
    std::vector<
        std::pair<std::pair<uint64_t, uint64_t>, std::deque<std::pair<std::string, std::string>>>>
        elements;

    std::deque<std::pair<std::string, std::string>> fields;
    fields.push_back({"field1", "value1"});
    fields.push_back({"field2", "value2"});
    elements.push_back({{1, 2}, fields});

    std::string result = RESPParser::stream(elements);
    EXPECT_NE(result.find("*1"), std::string::npos);
    EXPECT_NE(result.find("1-2"), std::string::npos);
    EXPECT_NE(result.find("field1"), std::string::npos);
    EXPECT_NE(result.find("value1"), std::string::npos);
}

TEST(RespParserTest, XRead) {
    std::vector<std::pair<std::string,
                          std::vector<std::pair<std::pair<uint64_t, uint64_t>,
                                                std::deque<std::pair<std::string, std::string>>>>>>
        elements;

    std::deque<std::pair<std::string, std::string>> fields;
    fields.push_back({"f1", "v1"});
    std::vector<
        std::pair<std::pair<uint64_t, uint64_t>, std::deque<std::pair<std::string, std::string>>>>
        inner;
    inner.push_back({{100, 1}, fields});
    elements.push_back({"mystream", inner});

    std::string result = RESPParser::xread(elements);
    EXPECT_NE(result.find("*1"), std::string::npos);
    EXPECT_NE(result.find("mystream"), std::string::npos);
    EXPECT_NE(result.find("100-1"), std::string::npos);
}

TEST(RespParserTest, Subscribe) {
    std::string result = RESPParser::subscribe({"subscribe", "channel", 1});
    EXPECT_EQ(result, "*3\r\n$9\r\nsubscribe\r\n$7\r\nchannel\r\n:1\r\n");
}

TEST(RespParserTest, GeoPos) {
    std::vector<std::pair<double, double>> coords = {
        {1.0, 2.0}, {360, 360} // Invalid
    };
    std::string result = RESPParser::geopos(coords);
    EXPECT_NE(result.find("*2"), std::string::npos);
    EXPECT_NE(result.find("*-1"), std::string::npos); // Invalid returns null array
}

TEST(RespParserTest, RoundTrip) {
    // Test encode -> decode round trip for various types
    std::vector<std::string> test_cases = {"+OK\r\n",   "-ERR error\r\n",
                                           ":1000\r\n", "$5\r\nhello\r\n",
                                           "$-1\r\n",   "*2\r\n$5\r\nhello\r\n$5\r\nworld\r\n",
                                           "*0\r\n",    "*-1\r\n"};

    for (const auto& tc : test_cases) {
        EXPECT_NO_THROW({
            auto parsed = RESPParser::parse_resp(tc);
            // Re-encode first element as bulk string (simplified)
            // Full round-trip would need type preservation
            // For simple strings, errors, integers, bulk strings: should have 1 element
            // For arrays: may have 0+ elements depending on array size
            // For null/empty arrays: correctly returns empty
        }) << "Failed to parse: "
           << tc;
    }
}