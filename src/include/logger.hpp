#ifndef LOGGER_H
#define LOGGER_H

#include <filesystem>
#include <fstream>
#include <iostream>
#include <mutex>
#include <string>

typedef enum { DEBUG, INFO, WARN, ERROR } LogLevel;

class Logger {
  public:
    static Logger& instance() {
        static Logger logger_instance;
        return logger_instance;
    }

    void set_level(LogLevel& level) {
        log_level = level;
    }

    bool enabled(LogLevel l) {
        return l >= log_level;
    }

    void set_log_file(const std::string& filename) {
        std::lock_guard<std::mutex> lock(mutex_);
        if (file_stream.is_open())
            file_stream.close();
        file_stream.open(filename, std::ios::app);
    }

    template <typename... Args>
    void log(LogLevel level, const char* file, int line, const char* func, Args&&... args) {
        if (level < log_level)
            return;

        std::lock_guard<std::mutex> lock(mutex_);
        std::ostream& out = file_stream.is_open() ? file_stream : std::cout;

        out << "[" << colorize(level) << "] " << timestamp() << " (" << func << ":"
            << short_filename(file) << ":" << line << "): ";

        (out << ... << args) << std::endl;
    }

    template <typename... Args>
    void debug(const char* file, int line, const char* func, Args&&... args) {
        log(LogLevel::DEBUG, file, line, func, std::forward<Args>(args)...);
    }

    template <typename... Args>
    void info(const char* file, int line, const char* func, Args&&... args) {
        log(LogLevel::INFO, file, line, func, std::forward<Args>(args)...);
    }

    template <typename... Args>
    void warn(const char* file, int line, const char* func, Args&&... args) {
        log(LogLevel::WARN, file, line, func, std::forward<Args>(args)...);
    }

    template <typename... Args>
    void error(const char* file, int line, const char* func, Args&&... args) {
        log(LogLevel::ERROR, file, line, func, std::forward<Args>(args)...);
    }

  private:
    Logger() = default;
    ~Logger() {
        if (file_stream.is_open())
            file_stream.close();
    }

    std::string timestamp() {
        using namespace std::chrono;
        auto now = system_clock::now();
        auto t = system_clock::to_time_t(now);
        std::tm tm = *std::localtime(&t);
        char buf[32];
        std::strftime(buf, sizeof(buf), "%Y-%m-%d %H:%M:%S", &tm);
        return std::string(buf);
    }

    std::string short_filename(const std::string& path) {
        return std::filesystem::path(path).filename().string();
    }

    std::string colorize(LogLevel level) {
        switch (level) {
        case LogLevel::DEBUG:
            return "\033[36mDEBUG\033[0m";
        case LogLevel::INFO:
            return "\033[32mINFO\033[0m";
        case LogLevel::WARN:
            return "\033[33mWARN\033[0m";
        case LogLevel::ERROR:
            return "\033[31mERROR\033[0m";
        }
        return "UNKNOWN";
    }

    LogLevel log_level = LogLevel::DEBUG;
    std::ofstream file_stream;
    std::mutex mutex_;
};

#endif