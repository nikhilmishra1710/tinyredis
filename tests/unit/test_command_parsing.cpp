#include "respParser.hpp"
#include "gtest/gtest.h"
#include <string>
#include <vector>

TEST(CommandParsingTest, ValidIntegers) {
    // Test various valid integer formats
    std::vector<std::pair<std::string, int>> test_cases = {{":0\r\n", 0},
                                                           {":1\r\n", 1},
                                                           {":-1\r\n", -1},
                                                           {":42\r\n", 42},
                                                           {":-42\r\n", -42},
                                                           {":2147483647\r\n", 2147483647},
                                                           {":-2147483648\r\n", -2147483648}};

    for (const auto& [input, expected] : test_cases) {
        auto result = RESPParser::parse_resp(input);
        ASSERT_EQ(result.size(), 1) << "Input: " << input;
        EXPECT_EQ(std::stoi(result[0]), expected) << "Input: " << input;
    }
}

TEST(CommandParsingTest, InvalidIntegers) {
    // These should throw or handle gracefully
    std::vector<std::string> invalid_cases = {
        ":abc\r\n",
        ":999999999999999999999\r\n", // Overflow
        ":\r\n",                      // Empty
        ":\n",                        // Missing \r
    };

    for (const auto& input : invalid_cases) {
        EXPECT_THROW(
            {
                try {
                    auto result = RESPParser::parse_resp(input);
                } catch (const std::exception&) {
                    throw; // Re-throw to be caught by EXPECT_THROW
                }
            },
            std::exception)
            << "Input: " << input;
    }
}

TEST(CommandParsingTest, BulkStringLengths) {
    std::vector<std::pair<std::string, std::string>> test_cases = {
        {"$0\r\n\r\n", ""},
        {"$5\r\nhello\r\n", "hello"},
        {"$1\r\na\r\n", "a"},
        {"$10\r\n0123456789\r\n", "0123456789"}};

    for (const auto& [input, expected] : test_cases) {
        auto result = RESPParser::parse_resp(input);
        ASSERT_EQ(result.size(), 1) << "Input: " << input;
        EXPECT_EQ(result[0], expected) << "Input: " << input;
    }
}

TEST(CommandParsingTest, ArrayLengths) {
    std::vector<std::pair<std::string, std::vector<std::string>>> test_cases = {
        {"*0\r\n", {}},
        {"*1\r\n$5\r\nhello\r\n", {"hello"}},
        {"*2\r\n$5\r\nhello\r\n$5\r\nworld\r\n", {"hello", "world"}},
        {"*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n", {"SET", "key", "value"}}};

    for (const auto& [input, expected] : test_cases) {
        auto result = RESPParser::parse_resp(input);
        ASSERT_EQ(result.size(), expected.size()) << "Input: " << input;
        for (size_t i = 0; i < expected.size(); ++i) {
            EXPECT_EQ(result[i], expected[i]) << "Input: " << input << " index: " << i;
        }
    }
}

TEST(CommandParsingTest, NullBulkString) {
    std::string input = "$-1\r\n";
    auto result = RESPParser::parse_resp(input);
    ASSERT_EQ(result.size(), 1);
    EXPECT_EQ(result[0], "");
}

TEST(CommandParsingTest, NullArray) {
    std::string input = "*-1\r\n";
    auto result = RESPParser::parse_resp(input);
    // Null array returns empty vector
    ASSERT_EQ(result.size(), 0);
}

TEST(CommandParsingTest, MultiRespParsing) {
    // Multiple commands in one buffer
    std::string input =
        "*2\r\n$4\r\nPING\r\n$4\r\nPONG\r\n*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n";
    auto result = RESPParser::parse_multi_resp(input);

    ASSERT_EQ(result.size(), 2);
    ASSERT_EQ(result[0].size(), 2);
    EXPECT_EQ(result[0][0], "PING");
    EXPECT_EQ(result[0][1], "PONG");

    ASSERT_EQ(result[1].size(), 3);
    EXPECT_EQ(result[1][0], "SET");
    EXPECT_EQ(result[1][1], "key");
    EXPECT_EQ(result[1][2], "value");
}

TEST(CommandParsingTest, PartialRespHandling) {
    // Test that parser can handle partial data (would need stateful parser)
    // Our current parser expects complete messages
    std::string partial1 = "*2\r\n$4\r\nPING";
    std::string partial2 = "\r\n$4\r\nPONG\r\n";

    // This should fail with current implementation
    EXPECT_THROW({ RESPParser::parse_resp(partial1); }, std::exception);
}

TEST(CommandParsingTest, LargeCommand) {
    // Test with large bulk string (10KB)
    std::string large_value(10000, 'x');
    std::string input = "*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$" + std::to_string(large_value.size()) +
                        "\r\n" + large_value + "\r\n";

    auto result = RESPParser::parse_resp(input);
    ASSERT_EQ(result.size(), 3);
    EXPECT_EQ(result[0], "SET");
    EXPECT_EQ(result[1], "key");
    EXPECT_EQ(result[2], large_value);
}

TEST(CommandParsingTest, SpecialCharactersInStrings) {
    // Test strings with special characters
    std::vector<std::string> test_strings = {
        "hello world",
        "hello\r\nworld",
        "hello\tworld",
        "hello\"world",
        "hello\\world",
        "🎉🎊🎈",   // Unicode
        "",         // Empty
        "\r\n\r\n", // Just CRLFs
    };

    for (const auto& s : test_strings) {
        std::string input = "$" + std::to_string(s.size()) + "\r\n" + s + "\r\n";
        auto result = RESPParser::parse_resp(input);
        ASSERT_EQ(result.size(), 1) << "String: " << s;
        EXPECT_EQ(result[0], s) << "String: " << s;
    }
}

TEST(CommandParsingTest, NegativeArrayIndices) {
    // Test LRANGE-style negative indices in commands
    // Negative indices are sent as bulk strings with value "-1"
    std::string input = "*4\r\n$6\r\nLRANGE\r\n$4\r\nlist\r\n$2\r\n-1\r\n$2\r\n-1\r\n";
    auto result = RESPParser::parse_resp(input);
    ASSERT_EQ(result.size(), 4);
    EXPECT_EQ(result[0], "LRANGE");
    EXPECT_EQ(result[1], "list");
    EXPECT_EQ(result[2], "-1");
    EXPECT_EQ(result[3], "-1");
}

TEST(CommandParsingTest, FloatScores) {
    // Test ZADD with float scores
    std::string input = "*4\r\n$4\r\nZADD\r\n$3\r\nkey\r\n$3\r\n1.5\r\n$3\r\nmem\r\n";
    auto result = RESPParser::parse_resp(input);
    ASSERT_EQ(result.size(), 4);
    EXPECT_EQ(result[0], "ZADD");
    EXPECT_EQ(result[1], "key");
    EXPECT_EQ(result[2], "1.5");
    EXPECT_EQ(result[3], "mem");
}