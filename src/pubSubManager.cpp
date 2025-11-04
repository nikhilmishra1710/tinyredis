#include "include/pubSubManager.hpp"
#include "include/logger_macro.hpp"
#include "include/respParser.hpp"
#include <mutex>
#include <shared_mutex>
#include <sys/socket.h>
#include <unordered_set>

int PubSubManager::subscribe(int client_fd, const std::string& channel) {
    try {
        std::unique_lock<std::shared_mutex> lock(pub_lock);
        channel_subscribers[channel].insert(client_fd);
        client_channels[client_fd].insert(channel);

        return client_channels[client_fd].size();
    } catch (...) {
        LOG_ERROR("Error in subscribe client_fd", client_fd, " channel: ", channel);
        return -1;
    }
}

int PubSubManager::publish(const std::string& channel, const std::string& message) {
    try {
        std::unique_lock<std::shared_mutex> lock(pub_lock);
        std::unordered_set<int> client_fds = channel_subscribers[channel];

        std::string updated_message = RESPParser::array({"message", channel, message});
        for (const auto fd : client_fds) {
            LOG_INFO("Sent message to fd: ", fd);
            send(fd, updated_message.c_str(), updated_message.size(), 0);
        }

        return client_fds.size();
    } catch (...) {
        LOG_ERROR("Error in subscribe message: ", message, " channel: ", channel);
        return -1;
    }
}

int PubSubManager::unsubscribe(int client_fd, const std::string& channel) {
    try {
        std::unique_lock<std::shared_mutex> lock(pub_lock);
        std::unordered_set<int> client_fds = channel_subscribers[channel];
        client_fds.erase(client_fd);
        channel_subscribers[channel] = client_fds;

        std::unordered_set<std::string> channel_sub = client_channels[client_fd];
        channel_sub.erase(channel);
        client_channels[client_fd] = channel_sub;

        return channel_sub.size();
    } catch (...) {
        LOG_ERROR("Error in unsubscribe fd: ", client_fd, " channel: ", channel);
        return -1;
    }
}