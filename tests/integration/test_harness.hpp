#pragma once

#include <arpa/inet.h>
#include <atomic>
#include <chrono>
#include <cstring>
#include <fcntl.h>
#include <iostream>
#include <mutex>
#include <netinet/in.h>
#include <poll.h>
#include <signal.h>
#include <stdexcept>
#include <string>
#include <sys/socket.h>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>
#include <vector>

// Simple debug logging for test harness
#define TEST_LOG_DEBUG(...)                                                                        \
    do {                                                                                           \
        std::cerr << "[TEST DEBUG] " << __VA_ARGS__ << std::endl;                                  \
    } while (0)

// Quote an argument for safe inclusion in a `sh -c` command line. Without this,
// multi-word arguments (e.g. --replicaof "127.0.0.1 6379") are split by the
// shell into separate argv entries, silently truncating the value.
inline std::string shell_quote(const std::string& s) {
    std::string out = "'";
    for (char c : s) {
        if (c == '\'') {
            out += "'\\''";
        } else {
            out += c;
        }
    }
    out += "'";
    return out;
}

// --- Cleanup-on-signal support --------------------------------------------
// Child servers are placed in their own session via setsid(), so they survive
// the test runner's process group. A Ctrl-C (SIGINT) to the runner therefore
// leaves them orphaned, squatting their ports and breaking subsequent runs.
// Track every spawned pid in a fixed, async-signal-safe registry and reap them
// if the runner is interrupted before the normal destructors can run.
inline constexpr int MAX_TRACKED_SERVERS = 128;
inline volatile sig_atomic_t g_tracked_pids[MAX_TRACKED_SERVERS];
inline volatile sig_atomic_t g_tracked_count = 0;

inline void redis_test_cleanup_handler(int signo) {
    for (int i = 0; i < g_tracked_count && i < MAX_TRACKED_SERVERS; ++i) {
        pid_t pid = g_tracked_pids[i];
        if (pid > 0)
            kill(-pid, SIGKILL);
    }
    _exit(128 + signo);
}

inline void install_cleanup_handler() {
    static bool installed = false;
    if (installed)
        return;
    installed = true;
    struct sigaction sa {};
    sa.sa_handler = redis_test_cleanup_handler;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = 0;
    sigaction(SIGINT, &sa, nullptr);
    sigaction(SIGTERM, &sa, nullptr);
}

inline void track_pid(pid_t pid) {
    int idx = g_tracked_count;
    if (idx >= 0 && idx < MAX_TRACKED_SERVERS) {
        g_tracked_pids[idx] = pid;
        g_tracked_count = idx + 1;
    }
}

inline void untrack_pid(pid_t pid) {
    for (int i = 0; i < g_tracked_count && i < MAX_TRACKED_SERVERS; ++i) {
        if (g_tracked_pids[i] == pid)
            g_tracked_pids[i] = -1;
    }
}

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

        // Build command. Defaults come first so caller-supplied args (which the
        // server parses left-to-right, last-wins) can override them.
        std::string cmd = "./build/redis";
        cmd += " --dir " + shell_quote(base_dir_);
        cmd += " --dbfilename 'test.rdb'";
        for (const auto& arg : args) {
            cmd += " " + shell_quote(arg);
        }

        // Start server in background
        pid_ = fork();
        if (pid_ == 0) {
            // Child process
            setsid();
            execl("/bin/sh", "sh", "-c", cmd.c_str(), (char*) nullptr);
            _exit(1);
        } else if (pid_ < 0) {
            throw std::runtime_error("Failed to fork server process");
        }
        install_cleanup_handler();
        track_pid(pid_);

        // Wait for server to start and find its port
        // We'll use a fixed port for now and find it via getsockname
        // Actually, let's use port 0 and have the server tell us
        // For simplicity, use a fixed port range and try to connect
        port_ = find_server_port();
        if (port_ == 0) {
            kill(-pid_, SIGTERM);
            waitpid(pid_, nullptr, 0);
            throw std::runtime_error("Server failed to start");
        }
    }

    ~RedisServerProcess() {
        if (pid_ > 0) {
            kill(-pid_, SIGTERM);
            waitpid(pid_, nullptr, 0);
            untrack_pid(pid_);
        }
        // Clean up temp directory
        std::string cleanup_cmd = "rm -rf " + base_dir_;
        system(cleanup_cmd.c_str());
    }

    int port() const {
        return port_;
    }

    bool is_running() const {
        if (pid_ <= 0)
            return false;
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
            if (sock < 0)
                continue;

            struct sockaddr_in addr {};
            addr.sin_family = AF_INET;
            addr.sin_port = htons(port);
            addr.sin_addr.s_addr = inet_addr("127.0.0.1");

            // Non-blocking connect with timeout
            fcntl(sock, F_SETFL, O_NONBLOCK);
            connect(sock, (struct sockaddr*) &addr, sizeof(addr));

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
        if (!dir)
            throw std::runtime_error("Failed to create temp directory");
        base_dir_ = dir;

        std::string cmd = "./build/redis --port " + std::to_string(port);
        // Use unique dbfilename per test to avoid state persistence. Defaults
        // come first so caller-supplied --dir/--dbfilename (e.g. fixture-based
        // persistence tests) override them.
        std::string db_filename = "test_" + std::to_string(port) + ".rdb";
        cmd += " --dir " + shell_quote(base_dir_);
        cmd += " --dbfilename " + shell_quote(db_filename);
        for (const auto& arg : args) {
            cmd += " " + shell_quote(arg);
        }

        pid_ = fork();
        if (pid_ == 0) {
            setsid();
            execl("/bin/sh", "sh", "-c", cmd.c_str(), (char*) nullptr);
            _exit(1);
        } else if (pid_ < 0) {
            throw std::runtime_error("Failed to fork");
        }
        install_cleanup_handler();
        track_pid(pid_);

        // Wait for server to be ready. If this throws, the object is not fully
        // constructed and ~RedisServerFixedPort will not run, so reap the child
        // here to avoid leaking it (and its port) on failure.
        try {
            wait_for_ready();
        } catch (...) {
            kill(-pid_, SIGKILL);
            waitpid(pid_, nullptr, 0);
            untrack_pid(pid_);
            throw;
        }
        // Give server a moment to fully initialize
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
        TEST_LOG_DEBUG("Test server started on port " + std::to_string(port_) + " with pid " +
                       std::to_string(pid_));
        TEST_LOG_DEBUG("Server command: ./build/redis --port " + std::to_string(port_) + " --dir " +
                       base_dir_ + " --dbfilename test_" + std::to_string(port_) + ".rdb");
    }

    ~RedisServerFixedPort() {
        if (pid_ > 0) {
            // Send SIGTERM first for graceful shutdown (whole process group:
            // the forked `sh` wrapper and the redis grandchild it spawns)
            kill(-pid_, SIGTERM);
            // Wait a bit for graceful shutdown
            std::this_thread::sleep_for(std::chrono::milliseconds(200));
            // Force kill the whole group unconditionally: the `sh` wrapper may
            // already be reaped while the redis grandchild still lingers.
            kill(-pid_, SIGKILL);
            waitpid(pid_, nullptr, 0);
            // Give OS time to clean up socket (avoid TIME_WAIT issues)
            std::this_thread::sleep_for(std::chrono::milliseconds(200));
            untrack_pid(pid_);
        }
        std::string cleanup_cmd = "rm -rf " + base_dir_;
        system(cleanup_cmd.c_str());
    }

    int port() const {
        return port_;
    }

    bool is_running() const {
        if (pid_ <= 0)
            return false;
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
                struct sockaddr_in addr {};
                addr.sin_family = AF_INET;
                addr.sin_port = htons(port_);
                addr.sin_addr.s_addr = inet_addr("127.0.0.1");
                if (connect(sock, (struct sockaddr*) &addr, sizeof(addr)) == 0) {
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
            if (sock_ < 0)
                throw std::runtime_error("Failed to create socket");

            struct sockaddr_in addr {};
            addr.sin_family = AF_INET;
            addr.sin_port = htons(port);
            if (inet_pton(AF_INET, host.c_str(), &addr.sin_addr) <= 0) {
                close(sock_);
                throw std::runtime_error("Invalid address");
            }

            if (connect(sock_, (struct sockaddr*) &addr, sizeof(addr)) == 0) {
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
        if (sock_ >= 0)
            close(sock_);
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
        std::string pipeline_buffer;
        for (size_t i = 0; i < cmds.size(); ++i) {
            responses.push_back(recv_response(5000, pipeline_buffer));
        }
        return responses;
    }

    // Get raw socket for advanced usage
    int fd() const {
        return sock_;
    }

  private:
    std::string recv_response(int timeout_ms, std::string& buffer) {
        auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
        std::string response;

        while (true) {
            // Try to parse what we have
            if (try_parse_response(buffer, response)) {
                std::string result = response;
                response.clear();
                return result;
            }

            // Check timeout
            if (std::chrono::steady_clock::now() > deadline) {
                throw std::runtime_error("Recv timeout");
            }

            // Wait for data
            struct pollfd pfd = {sock_, POLLIN, 0};
            int ret = poll(&pfd, 1, 100);
            if (ret < 0)
                throw std::runtime_error("Poll failed");
            if (ret == 0)
                continue;

            // Read data
            char buf[4096];
            ssize_t n = recv(sock_, buf, sizeof(buf), 0);
            if (n <= 0) {
                if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK))
                    continue;
                throw std::runtime_error("Connection closed or error");
            }
            buffer.append(buf, n);
        }
    }

    std::string recv_response(int timeout_ms = 5000) {
        std::string buffer;
        return recv_response(timeout_ms, buffer);
    }

    bool try_parse_response(std::string& response, std::string& value) {
        if (response.empty())
            return false;
        size_t pos = 0;
        if (!parse_value(response, pos))
            return false;
        value = response.substr(0, pos);
        response.erase(0, pos);
        return true;
    }

    // Parse a single RESP value starting at *pos*, advancing *pos* past it.
    // The cursor is shared across array elements so parsing never restarts
    // from the beginning of the buffer (which would recurse forever).
    bool parse_value(const std::string& s, size_t& pos) {
        if (pos >= s.size())
            return false;
        char type = s[pos];
        try {
            switch (type) {
            case '+': // Simple string
            case '-': // Error
                return parse_simple_string(s, pos);
            case ':': // Integer
                return parse_integer(s, pos);
            case '$': // Bulk string
                return parse_bulk_string(s, pos);
            case '*': // Array
                return parse_array(s, pos);
            default:
                return false;
            }
        } catch (...) {
            return false;
        }
    }

    bool parse_simple_string(const std::string& s, size_t& pos) {
        size_t end = s.find("\r\n", pos);
        if (end == std::string::npos)
            return false;
        pos = end + 2;
        return true;
    }

    bool parse_integer(const std::string& s, size_t& pos) {
        return parse_simple_string(s, pos);
    }

    bool parse_bulk_string(const std::string& s, size_t& pos) {
        if (s[pos] != '$')
            return false;
        size_t end = s.find("\r\n", pos + 1);
        if (end == std::string::npos)
            return false;

        long len = std::stol(s.substr(pos + 1, end - pos - 1));
        if (len == -1) { // Null bulk string
            pos = end + 2;
            return true;
        }

        size_t data_start = end + 2;
        if (data_start + len + 2 > s.size())
            return false;
        if (s.substr(data_start + len, 2) != "\r\n")
            return false;
        pos = data_start + len + 2;
        return true;
    }

    bool parse_array(const std::string& s, size_t& pos) {
        if (s[pos] != '*')
            return false;
        size_t end = s.find("\r\n", pos + 1);
        if (end == std::string::npos)
            return false;

        long count = std::stol(s.substr(pos + 1, end - pos - 1));
        if (count == -1) { // Null array
            pos = end + 2;
            return true;
        }

        pos = end + 2;
        for (long i = 0; i < count; ++i) {
            if (!parse_value(s, pos))
                return false;
        }
        return true;
    }
};

// Helper to get a unique port for each test (thread-safe)
inline int get_test_port() {
    static std::atomic<int> port_counter{16379};
    return port_counter.fetch_add(1);
}