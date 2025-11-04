#ifndef PUBSUB_H
#define PUBSUB_H

#include <shared_mutex>
#include <string>
#include <unordered_map>
#include <unordered_set>
// #include <vector>

class PubSubManager {
  public:
    int subscribe(int client_fd, const std::string& channel);

    // bool unsubscribe(int client_fd, const std::string& channel);
    // bool unsubscribe_all(int client_fd);

    // void publish(const std::string& channel, const std::string& message);
    // std::vector<std::string> get_channels(int client_fd);

  private:
    std::shared_mutex pub_lock;

    std::unordered_map<std::string, std::unordered_set<int>> channel_subscribers;
    std::unordered_map<int, std::unordered_set<std::string>> client_channels;
};

#endif