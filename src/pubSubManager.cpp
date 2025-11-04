#include "include/pubSubManager.hpp"
#include "include/logger_macro.hpp"
#include <mutex>
#include <shared_mutex>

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