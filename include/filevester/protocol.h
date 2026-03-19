#pragma once
#include <cstdint>
#include <queue>
#include <mutex>
#include <condition_variable>

namespace filevester {

    constexpr int CHUNK_SIZE = 8192;
    constexpr int QUEUE_MAX  = 1000;

    constexpr uint32_t FLAG_DATA  = 0;
    constexpr uint32_t FLAG_FETCH = 1;
    constexpr uint32_t FLAG_END   = 2;

    struct Packet {
        uint32_t sequence_number; // packet index within the stream
        uint32_t chunk_id;        // which raw chunk this compressed data belongs to
        uint32_t total_chunks;    // total number of chunks in the file
        uint32_t size;            // payload bytes (0 = end-of-stream)
        uint32_t flags;
        char     payload[CHUNK_SIZE];
    };

    class ThreadSafeQueue {
    private:
        std::queue<Packet> queue;
        std::mutex mutex;
        std::condition_variable cond_var;
    public:
        void push(const Packet& item);
        bool pop(Packet& item);
    };

} // namespace filevester