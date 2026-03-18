#include "filevester/node.h"
#include <iostream>
#include <fstream>
#include <cstring>
#include <arpa/inet.h>
#include <unistd.h>

namespace filevester {

Node::Node(int listen_port) : port_(listen_port), sockfd_(-1), running_(false) {}

Node::~Node() {
    stop();
}

void Node::start() {
    if (running_) return;

    sockfd_ = socket(AF_INET, SOCK_DGRAM, 0);
    if (sockfd_ < 0) {
        std::cerr << "[Node Error] Failed to create socket.\n";
        return;
    }

    struct timeval tv;
    tv.tv_sec = 1;
    tv.tv_usec = 0;
    setsockopt(sockfd_, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

    struct sockaddr_in servaddr{};
    servaddr.sin_family = AF_INET;
    servaddr.sin_addr.s_addr = INADDR_ANY;
    servaddr.sin_port = htons(port_);

    if (bind(sockfd_, (const struct sockaddr *)&servaddr, sizeof(servaddr)) < 0) {
        std::cerr << "[Node Error] Failed to bind to port " << port_ << ".\n";
        close(sockfd_);
        return;
    }

    running_ = true;
    listener_thread_ = std::thread(&Node::listen_loop, this);
    std::cout << "[Node] Listening for incoming files on port " << port_ << "...\n";
}

void Node::stop() {
    running_ = false;
    if (listener_thread_.joinable()) {
        listener_thread_.join();
    }
    if (sockfd_ >= 0) {
        close(sockfd_);
        sockfd_ = -1;
    }
}

void Node::listen_loop() {
    struct sockaddr_in cliaddr{};
    socklen_t len = sizeof(cliaddr);
    Packet buffer;

    while (running_) {
        int n = recvfrom(sockfd_, &buffer, sizeof(Packet), 0, (struct sockaddr *)&cliaddr, &len);

        if (n > 0) {
            if (buffer.sequence_number % 1000 == 0) {
                std::cout << "\r[Receiver] Inbound seq: " << buffer.sequence_number
                          << " from " << inet_ntoa(cliaddr.sin_addr) << std::flush;
            }
            if (buffer.size == 0) {
                std::cout << "\n[Receiver] File transfer complete.\n> " << std::flush;
            }
        }
    }
}

void Node::disk_reader(ThreadSafeQueue& queue, const std::string& filepath) {
    std::ifstream file(filepath, std::ios::binary);
    if (!file.is_open()) {
        std::cerr << "[Sender Error] Cannot open file: " << filepath << "\n";
        return;
    }

    uint32_t seq = 0;
    while (!file.eof()) {
        Packet pkt;
        pkt.sequence_number = seq++;
        file.read(pkt.payload, CHUNK_SIZE);
        pkt.size = file.gcount();
        if (pkt.size > 0) queue.push(pkt);
    }

    Packet end_pkt;
    end_pkt.sequence_number = seq;
    end_pkt.size = 0;
    queue.push(end_pkt);
    file.close();
}

void Node::network_writer(ThreadSafeQueue& queue, const std::string& target_ip, int target_port) {
    int send_sock = socket(AF_INET, SOCK_DGRAM, 0);
    struct sockaddr_in servaddr{};
    servaddr.sin_family = AF_INET;
    servaddr.sin_port = htons(target_port);
    inet_pton(AF_INET, target_ip.c_str(), &servaddr.sin_addr);

    int sndbuf = 10 * 1024 * 1024;
    setsockopt(send_sock, SOL_SOCKET, SO_SNDBUF, &sndbuf, sizeof(sndbuf));

    Packet pkt;
    while (true) {
        queue.pop(pkt);
        sendto(send_sock, &pkt, sizeof(Packet) - CHUNK_SIZE + pkt.size, MSG_CONFIRM,
               (const struct sockaddr *)&servaddr, sizeof(servaddr));

        if (pkt.size == 0) break;
    }
    close(send_sock);
    std::cout << "[Sender] File transfer to " << target_ip << ":" << target_port << " dispatched.\n";
}

void Node::send_file(const std::string& target_ip, int target_port, const std::string& filepath) {
    ThreadSafeQueue queue;
    std::cout << "[Sender] Starting pipeline to " << target_ip << "...\n";

    std::thread producer(disk_reader, std::ref(queue), filepath);
    std::thread consumer(network_writer, std::ref(queue), target_ip, target_port);
    
    producer.detach();
    consumer.detach();
}

} // namespace filevester