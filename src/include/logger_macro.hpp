#include "logger.hpp" // IWYU pragma: keep

#define LOG_DEBUG(...)                                                                             \
    Logger::instance().log(LogLevel::DEBUG, __FILE__, __LINE__, __func__, __VA_ARGS__)
#define LOG_INFO(...)                                                                              \
    Logger::instance().log(LogLevel::INFO, __FILE__, __LINE__, __func__, __VA_ARGS__)
#define LOG_WARN(...)                                                                              \
    Logger::instance().log(LogLevel::WARN, __FILE__, __LINE__, __func__, __VA_ARGS__)
#define LOG_ERROR(...)                                                                             \
    Logger::instance().log(LogLevel::ERROR, __FILE__, __LINE__, __func__, __VA_ARGS__)
