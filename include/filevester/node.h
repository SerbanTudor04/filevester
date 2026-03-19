#pragma once
#include <string>
#include <thread>
#include <atomic>
#include <vector>
#include "protocol.h"

namespace filevester {

    class Node {
    public:
        explicit Node(int listen_port, std::string output_dir);
        ~Node();

        void start();
        void stop();
        void send_file (const std::string& target_ip, int target_port,
                        const std::string& filepath);
        void fetch_file(const std::string& target_ip, int target_port,
                        const std::string& remote_path);

    private:
        int         port_;
        int         sockfd_;
        std::string output_dir_;
        std::atomic<bool> running_;
        std::thread listener_thread_;

        void listen_loop();
        void receive_file(const std::string& save_as);
        void serve_fetch (const std::string& remote_path,
                          const std::string& peer_ip, int peer_port);

        // Pipeline stages
        static void disk_reader    (ThreadSafeQueue& raw_q,
                                    const std::string& filepath);
        static void compressor_pool(ThreadSafeQueue& raw_q,
                                    ThreadSafeQueue& compressed_q,
                                    uint32_t total_chunks);
        static void network_writer (ThreadSafeQueue& compressed_q,
                                    const std::string& target_ip,
                                    int target_port);
    };

} // namespace filevester