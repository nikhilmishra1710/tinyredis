#include "logger.hpp" // IWYU pragma: keep

#define LOG_DEBUG(...)                                                                             \
    do {                                                                                           \
        if (Logger::instance().enabled(LogLevel::DEBUG))                                           \
            Logger::instance().log(LogLevel::DEBUG, __FILE__, __LINE__, __func__, __VA_ARGS__);     \
    } while (0)
#define LOG_INFO(...)                                                                              \
    do {                                                                                           \
        if (Logger::instance().enabled(LogLevel::INFO))                                            \
            Logger::instance().log(LogLevel::INFO, __FILE__, __LINE__, __func__, __VA_ARGS__);      \
    } while (0)
#define LOG_WARN(...)                                                                              \
    do {                                                                                           \
        if (Logger::instance().enabled(LogLevel::WARN))                                            \
            Logger::instance().log(LogLevel::WARN, __FILE__, __LINE__, __func__, __VA_ARGS__);      \
    } while (0)
#define LOG_ERROR(...)                                                                             \
    do {                                                                                           \
        if (Logger::instance().enabled(LogLevel::ERROR))                                           \
            Logger::instance().log(LogLevel::ERROR, __FILE__, __LINE__, __func__, __VA_ARGS__);     \
    } while (0)
