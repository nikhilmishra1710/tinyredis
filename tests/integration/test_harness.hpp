#pragma once

#include <string>
#include <vector>
#include <stdexcept>
#include <chrono>
#include <thread>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <unistd.h>
#include <fcntl.h>
#include <cstring>
#include <poll.h>
#include <signal.h>
#include <atomic>
#include <mutex>
#include <iostream>

// Simple debug logging for test harness
#define TEST_LOG_DEBUG(...) do { std::cerr << "[TEST DEBUG] " << __VA_ARGS__ << std::endl; } while(0)

class RedisServerProcess {
    pid_t pid_ = -1;
    int port_ = 0;
    std::string base_dir_;

public:
    explicit RedisServerProcess(const std::vector<std::string>& args = {},
                                const std::string& base_dir = "/tmp/redis-test") 
        : base_dir_(base_dir) {
        // Create unique directory for this test run
        char template_dir[] = "/tmp/redis-test-XXXXXX";
        char* dir = mkdtemp(template_dir);
        if (!dir) {
            throw std::runtime_error("Failed to create temp directory");
        }
        base_dir_ = dir;

        // Build command
        std::string cmd = "./build/redis";
        for (const auto& arg : args) {
            cmd += " " + arg;
        }
        cmd += " --dir " + base_dir_;
        cmd += " --dbfilename test.rdb";

        // Start server in background
        pid_ = fork();
        if (pid_ == 0) {
            // Child process
            setsid();
            execl("/bin/sh", "sh", "-c", cmd.c_str(), (char*)nullptr);
            _exit(1);
        } else if (pid_ < 0) {
            throw std::runtime_error("Failed to fork server process");
        }

        // Wait for server to start and find its port
        // We'll use a fixed port for now and find it via getsockname
        // Actually, let's use port 0 and have the server tell us
        // For simplicity, use a fixed port range and try to connect
        port_ = find_server_port();
        if (port_ == 0) {
            kill(pid_, SIGTERM);
            waitpid(pid_, nullptr, 0);
            throw std::runtime_error("Server failed to start");
        }
    }

    ~RedisServerProcess() {
        if (pid_ > 0) {
            kill(pid_, SIGTERM);
            waitpid(pid_, nullptr, 0);
        }
        // Clean up temp directory
        std::string cleanup_cmd = "rm -rf " + base_dir_;
        system(cleanup_cmd.c_str());
    }

    int port() const { return port_; }

    bool is_running() const {
        if (pid_ <= 0) return false;
        int status;
        pid_t result = waitpid(pid_, &status, WNOHANG);
        return result == 0;
    }

private:
    int find_server_port() {
        // Try to connect to find the port
        // Since we don't know the port, we'll scan a range
        // Better approach: pass --port 0 and parse server output
        // For now, use a fixed port and hope it's free
        for (int port = 16379; port < 16479; ++port) {
            int sock = socket(AF_INET, SOCK_STREAM, 0);
            if (sock < 0) continue;
            
            struct sockaddr_in addr{};
            addr.sin_family = AF_INET;
            addr.sin_port = htons(port);
            addr.sin_addr.s_addr = inet_addr("127.0.0.1");
            
            // Non-blocking connect with timeout
            fcntl(sock, F_SETFL, O_NONBLOCK);
            connect(sock, (struct sockaddr*)&addr, sizeof(addr));
            
            struct pollfd pfd = {sock, POLLOUT, 0};
            int ret = poll(&pfd, 1, 100);
            
            if (ret > 0 && (pfd.revents & POLLOUT)) {
                int err = 0;
                socklen_t len = sizeof(err);
                getsockopt(sock, SOL_SOCKET, SO_ERROR, &err, &len);
                close(sock);
                if (err == 0) {
                    return port;
                }
            }
            close(sock);
        }
        return 0;
    }
};

// Thread-safe function to get the server creation mutex
inline std::mutex& get_server_creation_mutex() {
    static std::mutex mutex;
    return mutex;
}

class RedisServerFixedPort {
    pid_t pid_ = -1;
    int port_;
    std::string base_dir_;

public:
    explicit RedisServerFixedPort(int port, const std::vector<std::string>& args = {},
                                  const std::string& base_dir = "") 
        : port_(port) {
        // Serialize server creation to avoid port binding conflicts in parallel tests
        std::lock_guard<std::mutex> lock(get_server_creation_mutex());
        
        char template_dir[] = "/tmp/redis-test-XXXXXX";
        char* dir = mkdtemp(template_dir);
        if (!dir) throw std::runtime_error("Failed to create temp directory");
        base_dir_ = dir;

        std::string cmd = "./build/redis --port " + std::to_string(port);
        for (const auto& arg : args) {
            cmd += " " + arg;
        }
        // Use unique dbfilename per test to avoid state persistence
        std::string db_filename = "test_" + std::to_string(port) + ".rdb";
        cmd += " --dir " + base_dir_;
        cmd += " --dbfilename " + db_filename;

        pid_ = fork();
        if (pid_ == 0) {
            setsid();
            execl("/bin/sh", "sh", "-c", cmd.c_str(), (char*)nullptr);
            _exit(1);
        } else if (pid_ < 0) {
            throw std::runtime_error("Failed to fork");
        }

        // Wait for server to be ready
        wait_for_ready();
        // Give server a moment to fully initialize
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
        TEST_LOG_DEBUG("Test server started on port " + std::to_string(port_) + " with pid " + std::to_string(pid_));
        TEST_LOG_DEBUG("Server command: ./build/redis --port " + std::to_string(port_) + " --dir " + base_dir_ + " --dbfilename test_" + std::to_string(port_) + ".rdb");
    }

    ~RedisServerFixedPort() {
        if (pid_ > 0) {
            // Send SIGTERM first for graceful shutdown
            kill(pid_, SIGTERM);
            // Wait a bit for graceful shutdown
            std::this_thread::sleep_for(std::chrono::milliseconds(200));
            // Check if process is still alive
            int status;
            pid_t result = waitpid(pid_, &status, WNOHANG);
            if (result == 0) {
                // Process still alive, force kill
                kill(pid_, SIGKILL);
                waitpid(pid_, nullptr, 0);
            }
            // Give OS time to clean up socket (avoid TIME_WAIT issues)
            std::this_thread::sleep_for(std::chrono::milliseconds(200));
        }
        std::string cleanup_cmd = "rm -rf " + base_dir_;
        system(cleanup_cmd.c_str());
    }

    int port() const { return port_; }

    bool is_running() const {
        if (pid_ <= 0) return false;
        int status;
        pid_t result = waitpid(pid_, &status, WNOHANG);
        return result == 0;
    }

private:
    void wait_for_ready() {
        TEST_LOG_DEBUG("Waiting for server on port " + std::to_string(port_));
        for (int i = 0; i < 100; ++i) {
            int sock = socket(AF_INET, SOCK_STREAM, 0);
            if (sock >= 0) {
                struct sockaddr_in addr{};
                addr.sin_family = AF_INET;
                addr.sin_port = htons(port_);
                addr.sin_addr.s_addr = inet_addr("127.0.0.1");
                if (connect(sock, (struct sockaddr*)&addr, sizeof(addr)) == 0) {
                    close(sock);
                    TEST_LOG_DEBUG("Server ready on port " + std::to_string(port_));
                    return;
                }
                close(sock);
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
        throw std::runtime_error("Server not ready on port " + std::to_string(port_));
    }
};

class RespClient {
    int sock_ = -1;
    std::string recv_buffer_;

public:
    explicit RespClient(const std::string& host, int port) {
        // Retry connection a few times to handle temporary server unavailability
        for (int attempt = 0; attempt < 5; ++attempt) {
            sock_ = socket(AF_INET, SOCK_STREAM, 0);
            if (sock_ < 0) throw std::runtime_error("Failed to create socket");

            struct sockaddr_in addr{};
            addr.sin_family = AF_INET;
            addr.sin_port = htons(port);
            if (inet_pton(AF_INET, host.c_str(), &addr.sin_addr) <= 0) {
                close(sock_);
                throw std::runtime_error("Invalid address");
            }

            if (connect(sock_, (struct sockaddr*)&addr, sizeof(addr)) == 0) {
                // Set non-blocking for recv with timeout
                fcntl(sock_, F_SETFL, O_NONBLOCK);
                return;
            }
            close(sock_);
            if (attempt < 4) {
                std::this_thread::sleep_for(std::chrono::milliseconds(100));
            }
        }
        throw std::runtime_error("Connection failed after retries");
    }

    ~RespClient() {
        if (sock_ >= 0) close(sock_);
    }

    // Send raw RESP command and return parsed response
    std::string send(const std::string& resp_command) {
        if (::send(sock_, resp_command.c_str(), resp_command.size(), 0) < 0) {
            throw std::runtime_error("Send failed");
        }
        return recv_response();
    }

    // Send array command (vector of strings) - auto-formats as RESP array
    std::string send_array(const std::vector<std::string>& cmd) {
        std::string resp = "*" + std::to_string(cmd.size()) + "\r\n";
        for (const auto& arg : cmd) {
            resp += "$" + std::to_string(arg.size()) + "\r\n" + arg + "\r\n";
        }
        return send(resp);
    }

    // Send multiple commands at once (pipelining)
    std::vector<std::string> send_pipeline(const std::vector<std::vector<std::string>>& cmds) {
        std::string all_resp;
        for (const auto& cmd : cmds) {
            all_resp += "*" + std::to_string(cmd.size()) + "\r\n";
            for (const auto& arg : cmd) {
                all_resp += "$" + std::to_string(arg.size()) + "\r\n" + arg + "\r\n";
            }
        }
        if (::send(sock_, all_resp.c_str(), all_resp.size(), 0) < 0) {
            throw std::runtime_error("Pipeline send failed");
        }
        
        std::vector<std::string> responses;
        for (size_t i = 0; i < cmds.size(); ++i) {
            responses.push_back(recv_response());
        }
        return responses;
    }

    // Get raw socket for advanced usage
    int fd() const { return sock_; }

private:
    std::string recv_response(int timeout_ms = 5000) {
        auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
        std::string response;

        while (true) {
            // Try to parse what we have
            if (try_parse_response(response)) {
                return response;
            }

            // Check timeout
            if (std::chrono::steady_clock::now() > deadline) {
                throw std::runtime_error("Recv timeout");
            }

            // Wait for data
            struct pollfd pfd = {sock_, POLLIN, 0};
            int ret = poll(&pfd, 1, 100);
            if (ret < 0) throw std::runtime_error("Poll failed");
            if (ret == 0) continue;

            // Read data
            char buf[4096];
            ssize_t n = recv(sock_, buf, sizeof(buf), 0);
            if (n <= 0) {
                if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) continue;
                throw std::runtime_error("Connection closed or error");
            }
            response.append(buf, n);
        }
    }

    bool try_parse_response(std::string& response) {
        if (response.empty()) return false;

        char type = response[0];
        size_t pos = 0;

        try {
            switch (type) {
                case '+': // Simple string
                    return parse_simple_string(response, pos);
                case '-': // Error
                    return parse_simple_string(response, pos);
                case ':': // Integer
                    return parse_integer(response, pos);
                case '$': // Bulk string
                    return parse_bulk_string(response, pos);
                case '*': // Array
                    return parse_array(response, pos);
                default:
                    return false;
            }
        } catch (...) {
            return false;
        }
    }

    bool parse_simple_string(const std::string& s, size_t& pos) {
        size_t end = s.find("\r\n", pos);
        if (end == std::string::npos) return false;
        pos = end + 2;
        return true;
    }

    bool parse_integer(const std::string& s, size_t& pos) {
        return parse_simple_string(s, pos);
    }

    bool parse_bulk_string(const std::string& s, size_t& pos) {
        if (s[pos] != '$') return false;
        size_t end = s.find("\r\n", pos + 1);
        if (end == std::string::npos) return false;
        
        long len = std::stol(s.substr(pos + 1, end - pos - 1));
        if (len == -1) { // Null bulk string
            pos = end + 2;
            return true;
        }
        
        size_t data_start = end + 2;
        if (data_start + len + 2 > s.size()) return false;
        if (s.substr(data_start + len, 2) != "\r\n") return false;
        pos = data_start + len + 2;
        return true;
    }

    bool parse_array(const std::string& s, size_t& pos) {
        if (s[pos] != '*') return false;
        size_t end = s.find("\r\n", pos + 1);
        if (end == std::string::npos) return false;
        
        long count = std::stol(s.substr(pos + 1, end - pos - 1));
        if (count == -1) { // Null array
            pos = end + 2;
            return true;
        }
        
        pos = end + 2;
        for (long i = 0; i < count; ++i) {
            size_t saved = pos;
            if (!try_parse_response(const_cast<std::string&>(s))) return false;
        }
        return true;
    }
};

// Helper to get a unique port for each test (thread-safe)
inline int get_test_port() {
    static std::atomic<int> port_counter{16379};
    return port_counter.fetch_add(1);
}