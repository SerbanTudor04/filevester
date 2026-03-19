#include "filevester/node.h"
#include "filevester/compressor.h"
#include <iostream>
#include <fstream>
#include <cstring>
#include <map>
#include <arpa/inet.h>
#include <unistd.h>
#include <filesystem>
#include <thread>

namespace fs = std::filesystem;

namespace filevester {

// ── Helpers ───────────────────────────────────────────────────────────────────

static int num_threads() {
    int n = (int)std::thread::hardware_concurrency();
    return n > 0 ? n : 4;
}

// ── Lifecycle ─────────────────────────────────────────────────────────────────

Node::Node(int listen_port, std::string output_dir)
    : port_(listen_port), output_dir_(std::move(output_dir)),
      sockfd_(-1), running_(false) {}

Node::~Node() { stop(); }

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
    std::cout << "[Node] Listening on port " << port_
              << " | compressor threads: " << num_threads() << "\n";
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
            std::string remote_path(buf.payload, strnlen(buf.payload, CHUNK_SIZE));
            std::string peer_ip  = inet_ntoa(peer.sin_addr);
            int         peer_port = ntohs(peer.sin_port);
            std::cout << "\n[Node] Pull request: \"" << remote_path
                      << "\" from " << peer_ip << ":" << peer_port << "\n> " << std::flush;
            std::thread([this, remote_path, peer_ip, peer_port]() {
                serve_fetch(remote_path, peer_ip, peer_port);
            }).detach();
        }
    }
}

// ── Pipeline stage 1: disk → raw queue ───────────────────────────────────────

void Node::disk_reader(ThreadSafeQueue& raw_q, const std::string& filepath) {
    std::ifstream file(filepath, std::ios::binary);
    if (!file.is_open()) {
        std::cerr << "[Reader] Cannot open: " << filepath << "\n";
        Packet end{}; end.flags = FLAG_END; end.size = 0;
        raw_q.push(end);
        return;
    }

    uint32_t chunk_id = 0;
    while (!file.eof()) {
        Packet pkt{};
        file.read(pkt.payload, CHUNK_SIZE);
        pkt.size            = (uint32_t)file.gcount();
        pkt.chunk_id        = chunk_id++;
        pkt.flags           = FLAG_DATA;
        pkt.sequence_number = pkt.chunk_id;
        if (pkt.size > 0) raw_q.push(pkt);
    }

    // One sentinel per compressor thread so all of them wake and exit
    int nthreads = num_threads();
    for (int i = 0; i < nthreads; ++i) {
        Packet end{};
        end.flags = FLAG_END;
        end.size  = 0;
        raw_q.push(end);
    }
    file.close();
}

// ── Pipeline stage 2: raw queue → compress → compressed queue ────────────────
// Spawns num_threads() worker threads internally; each pops a raw chunk,
// compresses it independently, and pushes the result.
// When all workers are done it pushes a single FLAG_END into compressed_q.

void Node::compressor_pool(ThreadSafeQueue& raw_q,
                           ThreadSafeQueue& compressed_q,
                           uint32_t         total_chunks) {
    int nthreads = num_threads();
    std::atomic<int> done_workers{0};

    auto worker = [&]() {
        Packet raw{};
        while (true) {
            raw_q.pop(raw);
            if (raw.flags == FLAG_END) break;

            // Compress the raw chunk payload
            auto cdata = compress(
                reinterpret_cast<const uint8_t*>(raw.payload), raw.size);

            // A compressed chunk may exceed CHUNK_SIZE, so split into packets
            uint32_t seq = raw.chunk_id; // first packet for this chunk reuses chunk_id
            size_t   pos = 0;
            while (pos < cdata.size()) {
                Packet out{};
                out.chunk_id     = raw.chunk_id;
                out.total_chunks = total_chunks;
                out.flags        = FLAG_DATA;
                out.size         = (uint32_t)std::min((size_t)CHUNK_SIZE,
                                                       cdata.size() - pos);
                out.sequence_number = seq++;
                memcpy(out.payload, cdata.data() + pos, out.size);
                pos += out.size;
                compressed_q.push(out);
            }
        }

        // Last worker out pushes the end sentinel
        if (++done_workers == nthreads) {
            Packet end{};
            end.flags = FLAG_END;
            end.size  = 0;
            compressed_q.push(end);
        }
    };

    std::vector<std::thread> workers;
    workers.reserve(nthreads);
    for (int i = 0; i < nthreads; ++i)
        workers.emplace_back(worker);
    for (auto& t : workers) t.join();
}

// ── Pipeline stage 3: compressed queue → UDP ─────────────────────────────────

void Node::network_writer(ThreadSafeQueue& compressed_q,
                          const std::string& target_ip, int target_port) {
    int sock = socket(AF_INET, SOCK_DGRAM, 0);
    struct sockaddr_in dst{};
    dst.sin_family = AF_INET;
    dst.sin_port   = htons(target_port);
    inet_pton(AF_INET, target_ip.c_str(), &dst.sin_addr);

    int sndbuf = 10 * 1024 * 1024;
    setsockopt(sock, SOL_SOCKET, SO_SNDBUF, &sndbuf, sizeof(sndbuf));

    Packet pkt{};
    uint64_t total_sent = 0;
    while (true) {
        compressed_q.pop(pkt);
        if (pkt.flags == FLAG_END) {
            sendto(sock, &pkt, sizeof(Packet) - CHUNK_SIZE, 0,
                   (const struct sockaddr*)&dst, sizeof(dst));
            break;
        }
        size_t sz = sizeof(Packet) - CHUNK_SIZE + pkt.size;
        sendto(sock, &pkt, sz, 0, (const struct sockaddr*)&dst, sizeof(dst));
        total_sent += pkt.size;

        if (pkt.sequence_number % 500 == 0)
            std::cout << "\r[Sender] Sent ~" << (total_sent / 1024)
                      << " KB compressed" << std::flush;
    }
    close(sock);
    std::cout << "\n[Sender] Done → " << target_ip << ":" << target_port << "\n";
}

// ── send_file: wire up the three-stage pipeline ───────────────────────────────

void Node::send_file(const std::string& target_ip, int target_port,
                     const std::string& filepath) {
    // Count chunks upfront so receivers know when they're done
    uint32_t total_chunks = 0;
    {
        std::ifstream f(filepath, std::ios::binary | std::ios::ate);
        if (!f.is_open()) { std::cerr << "[Sender] Cannot open: " << filepath << "\n"; return; }
        auto bytes = f.tellg();
        total_chunks = (uint32_t)(((std::streamoff)bytes + CHUNK_SIZE - 1) / CHUNK_SIZE);
    }

    std::cout << "[Sender] " << filepath << " → " << total_chunks
              << " chunks, " << num_threads() << " compressor threads\n";

    std::thread([target_ip, target_port, filepath, total_chunks]() {
        ThreadSafeQueue raw_q, compressed_q;

        std::thread reader  (disk_reader,    std::ref(raw_q), filepath);
        std::thread comppool([&]() {
            compressor_pool(raw_q, compressed_q, total_chunks);
        });
        std::thread writer  (network_writer, std::ref(compressed_q),
                             target_ip, target_port);

        reader.join();
        comppool.join();
        writer.join();
    }).detach();
}

// ── receive_file: parallel decompress → ordered disk write ───────────────────

void Node::receive_file(const std::string& save_as) {
    std::cout << "[Receiver] Waiting for stream → " << save_as << "\n";

    // Stage 1: receive UDP packets, accumulate compressed bytes per chunk_id
    std::map<uint32_t, std::vector<uint8_t>> compressed_chunks;
    uint32_t total_chunks = 0;
    uint64_t packets_rcvd = 0;

    {
        struct sockaddr_in peer{};
        socklen_t len = sizeof(peer);
        Packet buf{};

        while (true) {
            int n = recvfrom(sockfd_, &buf, sizeof(Packet), 0,
                             (struct sockaddr*)&peer, &len);
            if (n <= 0) continue;
            if (buf.flags == FLAG_END) break;

            total_chunks = buf.total_chunks;
            auto& cv = compressed_chunks[buf.chunk_id];
            cv.insert(cv.end(), buf.payload, buf.payload + buf.size);

            if (++packets_rcvd % 500 == 0)
                std::cout << "\r[Receiver] Chunks: " << compressed_chunks.size()
                          << "/" << total_chunks << std::flush;
        }
    }

    std::cout << "\n[Receiver] Decompressing " << total_chunks
              << " chunks with " << num_threads() << " threads...\n";

    // Stage 2 + 3: parallel decompressor pool feeds an ordered disk writer
    // via a map-based reorder buffer protected by a mutex.
    std::map<uint32_t, std::vector<uint8_t>> ready;  // decompressed, waiting for in-order write
    std::mutex                                ready_mtx;
    std::condition_variable                   ready_cv;
    std::atomic<uint32_t>                     next_decompress{0};
    std::atomic<uint32_t>                     next_write{0};
    std::atomic<bool>                         decomp_done{false};

    // Disk writer thread — wakes whenever a new chunk lands in ready,
    // drains all consecutive chunks that are present, writes them in order.
    std::thread writer([&]() {
        std::ofstream out(save_as, std::ios::binary);
        uint64_t total_bytes = 0;

        while (true) {
            std::unique_lock<std::mutex> lk(ready_mtx);
            ready_cv.wait(lk, [&]() {
                return ready.count(next_write) || (decomp_done && ready.empty());
            });

            // Drain all consecutive chunks that have arrived
            while (true) {
                auto it = ready.find(next_write);
                if (it == ready.end()) break;

                out.write(reinterpret_cast<const char*>(it->second.data()),
                          (std::streamsize)it->second.size());
                total_bytes += it->second.size();
                ready.erase(it);
                ++next_write;
            }

            if (decomp_done && ready.empty()) break;
        }

        out.close();
        std::cout << "[Receiver] Saved " << total_bytes
                  << " bytes → " << save_as << "\n> " << std::flush;
    });

    // Decompressor pool — threads race for the next chunk_id to decompress,
    // then insert into the reorder buffer and wake the writer.
    {
        std::vector<std::thread> workers;
        workers.reserve(num_threads());

        for (int t = 0; t < num_threads(); ++t) {
            workers.emplace_back([&]() {
                while (true) {
                    uint32_t cid = next_decompress.fetch_add(1);
                    if (cid >= total_chunks) break;

                    auto it = compressed_chunks.find(cid);
                    if (it == compressed_chunks.end()) {
                        std::cerr << "[Receiver] Missing chunk " << cid << "\n";
                        // Still need to insert a placeholder so the writer
                        // doesn't stall waiting for a chunk that never arrives.
                        std::unique_lock<std::mutex> lk(ready_mtx);
                        ready[cid] = {};
                        ready_cv.notify_one();
                        continue;
                    }

                    auto raw = decompress(it->second.data(), it->second.size());

                    {
                        std::unique_lock<std::mutex> lk(ready_mtx);
                        ready[cid] = std::move(raw);
                        ready_cv.notify_one();
                    }
                }
            });
        }

        for (auto& w : workers) w.join();
    }

    // Signal the writer that no more chunks are coming
    {
        std::unique_lock<std::mutex> lk(ready_mtx);
        decomp_done = true;
    }
    ready_cv.notify_one();
    writer.join();
}

// ── serve_fetch / fetch_file ──────────────────────────────────────────────────

void Node::serve_fetch(const std::string& remote_path,
                       const std::string& peer_ip, int peer_port) {
    if (!fs::exists(remote_path)) {
        std::cerr << "[Serve] Not found: " << remote_path << "\n"; return;
    }
    send_file(peer_ip, peer_port, remote_path);
}

void Node::fetch_file(const std::string& target_ip, int target_port,
                      const std::string& remote_path) {
    std::cout << "[Fetch] Requesting \"" << remote_path
              << "\" from " << target_ip << ":" << target_port << "\n";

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

    std::string save_as = (fs::path(output_dir_) /
                           fs::path(remote_path).filename()).string();
    std::thread([this, save_as]() {
        receive_file(save_as);
    }).detach();
}

} // namespace filevester