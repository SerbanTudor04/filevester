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
        void send_file(const std::string& target_ip, int target_port,
                       const std::string& filepath);
        void fetch_file(const std::string& target_ip, int target_port,
                        const std::string& remote_path);

    private:
        int port_;
        int sockfd_;
        std::atomic<bool> running_;
        std::thread listener_thread_;

        void listen_loop();

        // Send pipeline (compress → queue → UDP)
        static void disk_reader   (ThreadSafeQueue& queue, const std::string& filepath);
        static void network_writer(ThreadSafeQueue& queue, const std::string& target_ip,
                                   int target_port);

        // Receive pipeline (UDP → decompress → disk)
        void receive_file(const std::string& save_as);

        // Serve a fetch request from a remote peer
        void serve_fetch(const std::string& remote_path,
                         const std::string& peer_ip, int peer_port);
    };

} // namespace filevester