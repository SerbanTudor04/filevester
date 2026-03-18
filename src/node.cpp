#include "filevester/node.h"
#include "filevester/compressor.h"
#include <iostream>
#include <fstream>
#include <cstring>
#include <arpa/inet.h>
#include <unistd.h>
#include <filesystem>

namespace fs = std::filesystem;

namespace filevester {

Node::Node(int listen_port) : port_(listen_port), sockfd_(-1), running_(false) {}
Node::~Node() { stop(); }

// ── Lifecycle ─────────────────────────────────────────────────────────────────

void Node::start() {
    if (running_) return;

    sockfd_ = socket(AF_INET, SOCK_DGRAM, 0);
    if (sockfd_ < 0) { std::cerr << "[Node] Failed to create socket.\n"; return; }

    struct timeval tv{ 1, 0 };
    setsockopt(sockfd_, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

    struct sockaddr_in addr{};
    addr.sin_family      = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port        = htons(port_);

    if (bind(sockfd_, (const struct sockaddr*)&addr, sizeof(addr)) < 0) {
        std::cerr << "[Node] Failed to bind port " << port_ << ".\n";
        close(sockfd_); return;
    }

    running_ = true;
    listener_thread_ = std::thread(&Node::listen_loop, this);
    std::cout << "[Node] Listening on port " << port_ << "...\n";
}

void Node::stop() {
    running_ = false;
    if (listener_thread_.joinable()) listener_thread_.join();
    if (sockfd_ >= 0) { close(sockfd_); sockfd_ = -1; }
}

// ── Listen loop ───────────────────────────────────────────────────────────────

void Node::listen_loop() {
    struct sockaddr_in peer{};
    socklen_t len = sizeof(peer);
    Packet buf{};

    while (running_) {
        int n = recvfrom(sockfd_, &buf, sizeof(Packet), 0,
                         (struct sockaddr*)&peer, &len);
        if (n <= 0) continue;

        if (buf.flags == FLAG_FETCH) {
            // Remote wants us to send them a file
            std::string remote_path(buf.payload,
                                    strnlen(buf.payload, CHUNK_SIZE));
            std::string peer_ip = inet_ntoa(peer.sin_addr);
            int         peer_port = ntohs(peer.sin_port);
            std::cout << "\n[Node] Fetch request for \"" << remote_path
                      << "\" from " << peer_ip << ":" << peer_port << "\n> " << std::flush;

            std::thread([this, remote_path, peer_ip, peer_port]() {
                serve_fetch(remote_path, peer_ip, peer_port);
            }).detach();

        } else if (buf.flags == FLAG_DATA || buf.flags == FLAG_END) {
            // Incoming data stream — filename is in the first packet's payload
            // (handled inside receive_file; this branch won't normally hit here
            //  because receive_file runs its own recvfrom loop)
        }
    }
}

// ── Outbound: send_file ───────────────────────────────────────────────────────

void Node::disk_reader(ThreadSafeQueue& queue, const std::string& filepath) {
    std::ifstream file(filepath, std::ios::binary);
    if (!file.is_open()) {
        std::cerr << "[Sender] Cannot open: " << filepath << "\n";
        Packet end{}; end.size = 0; end.flags = FLAG_END;
        queue.push(end);
        return;
    }

    // Read entire file then compress
    std::vector<uint8_t> raw((std::istreambuf_iterator<char>(file)),
                              std::istreambuf_iterator<char>());
    file.close();

    std::cout << "[Sender] Compressing " << raw.size() << " bytes...\n";
    auto compressed = compress(raw.data(), raw.size());
    std::cout << "[Sender] Compressed to " << compressed.size() << " bytes ("
              << (100 * compressed.size() / std::max(raw.size(), (size_t)1)) << "%).\n";

    uint32_t seq = 0;
    size_t   pos = 0;
    while (pos < compressed.size()) {
        Packet pkt{};
        pkt.sequence_number = seq++;
        pkt.flags           = FLAG_DATA;
        pkt.size            = (uint32_t)std::min((size_t)CHUNK_SIZE,
                                                  compressed.size() - pos);
        memcpy(pkt.payload, compressed.data() + pos, pkt.size);
        pos += pkt.size;
        queue.push(pkt);
    }

    Packet end{};
    end.sequence_number = seq;
    end.size            = 0;
    end.flags           = FLAG_END;
    queue.push(end);
}

void Node::network_writer(ThreadSafeQueue& queue,
                          const std::string& target_ip, int target_port) {
    int sock = socket(AF_INET, SOCK_DGRAM, 0);
    struct sockaddr_in dst{};
    dst.sin_family = AF_INET;
    dst.sin_port   = htons(target_port);
    inet_pton(AF_INET, target_ip.c_str(), &dst.sin_addr);

    int sndbuf = 10 * 1024 * 1024;
    setsockopt(sock, SOL_SOCKET, SO_SNDBUF, &sndbuf, sizeof(sndbuf));

    Packet pkt{};
    while (true) {
        queue.pop(pkt);
        size_t send_size = sizeof(Packet) - CHUNK_SIZE + pkt.size;
        sendto(sock, &pkt, send_size, 0,
               (const struct sockaddr*)&dst, sizeof(dst));
        if (pkt.flags == FLAG_END) break;
    }
    close(sock);
    std::cout << "[Sender] Done → " << target_ip << ":" << target_port << "\n";
}

void Node::send_file(const std::string& target_ip, int target_port,
                     const std::string& filepath) {
    std::cout << "[Sender] Starting pipeline to " << target_ip << "...\n";
    std::thread([target_ip, target_port, filepath]() {
        ThreadSafeQueue queue;
        std::thread producer(disk_reader,    std::ref(queue), filepath);
        std::thread consumer(network_writer, std::ref(queue), target_ip, target_port);
        producer.join();
        consumer.join();
    }).detach();
}

// ── Inbound: receive_file ─────────────────────────────────────────────────────
// Blocks until the full compressed stream arrives, then decompresses to disk.

void Node::receive_file(const std::string& save_as) {
    // Temporary socket just for this transfer so we don't conflict with
    // the listener on the main port. We reuse sockfd_ since the caller
    // (serve_fetch path) drives this from the peer's chosen ephemeral port.
    // For fetch responses the data arrives on our listen port, so we read
    // directly from sockfd_ here.

    std::vector<uint8_t> compressed;
    struct sockaddr_in peer{};
    socklen_t len = sizeof(peer);
    Packet buf{};

    std::cout << "[Receiver] Awaiting data stream...\n";
    while (true) {
        int n = recvfrom(sockfd_, &buf, sizeof(Packet), 0,
                         (struct sockaddr*)&peer, &len);
        if (n <= 0) continue; // timeout — keep waiting

        if (buf.flags == FLAG_END) break;

        if (buf.flags == FLAG_DATA) {
            compressed.insert(compressed.end(),
                              buf.payload, buf.payload + buf.size);
            if (buf.sequence_number % 500 == 0)
                std::cout << "\r[Receiver] Packets: " << buf.sequence_number
                          << std::flush;
        }
    }

    std::cout << "\n[Receiver] Decompressing " << compressed.size() << " bytes...\n";
    auto raw = decompress(compressed.data(), compressed.size());

    std::ofstream out(save_as, std::ios::binary);
    out.write(reinterpret_cast<const char*>(raw.data()), raw.size());
    out.close();
    std::cout << "[Receiver] Saved " << raw.size() << " bytes → " << save_as << "\n> " << std::flush;
}

// ── serve_fetch: called when a peer asks us for a file ────────────────────────

void Node::serve_fetch(const std::string& remote_path,
                       const std::string& peer_ip, int peer_port) {
    if (!fs::exists(remote_path)) {
        std::cerr << "[Serve] File not found: " << remote_path << "\n";
        return;
    }
    std::cout << "[Serve] Sending \"" << remote_path
              << "\" → " << peer_ip << ":" << peer_port << "\n";
    send_file(peer_ip, peer_port, remote_path);
}

// ── fetch_file: send a fetch request and receive the response ─────────────────

void Node::fetch_file(const std::string& target_ip, int target_port,
                      const std::string& remote_path) {
    std::cout << "[Fetch] Requesting \"" << remote_path
              << "\" from " << target_ip << ":" << target_port << "\n";

    // Send the control packet
    int sock = socket(AF_INET, SOCK_DGRAM, 0);
    struct sockaddr_in dst{};
    dst.sin_family = AF_INET;
    dst.sin_port   = htons(target_port);
    inet_pton(AF_INET, target_ip.c_str(), &dst.sin_addr);

    Packet req{};
    req.flags = FLAG_FETCH;
    req.size  = (uint32_t)std::min(remote_path.size(), (size_t)CHUNK_SIZE);
    memcpy(req.payload, remote_path.c_str(), req.size);
    sendto(sock, &req, sizeof(Packet) - CHUNK_SIZE + req.size, 0,
           (const struct sockaddr*)&dst, sizeof(dst));
    close(sock);

    // The remote will stream back to our listen port; receive it there
    std::string save_as = fs::path(remote_path).filename().string();
    std::thread([this, save_as]() {
        receive_file(save_as);
    }).detach();
}

} // namespace filevester