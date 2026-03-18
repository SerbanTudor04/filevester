#pragma once
#include <string>
#include <thread>
#include <atomic>
#include "protocol.h"

namespace filevester {

    class Node {
    public:
        explicit Node(int listen_port);
        ~Node();

        void start();
        void stop();
        void send_file(const std::string& target_ip, int target_port, const std::string& filepath);

    private:
        int port_;
        int sockfd_;
        std::atomic<bool> running_;
        std::thread listener_thread_;

        void listen_loop();
        static void disk_reader(ThreadSafeQueue& queue, const std::string& filepath);
        static void network_writer(ThreadSafeQueue& queue, const std::string& target_ip, int target_port);
    };

} // namespace filevester