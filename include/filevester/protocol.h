#pragma once
#include <cstdint>
#include <queue>
#include <mutex>
#include <condition_variable>

namespace filevester {

    constexpr int CHUNK_SIZE = 8192;
    constexpr int QUEUE_MAX  = 1000;

    // Packet flags
    constexpr uint32_t FLAG_DATA    = 0;
    constexpr uint32_t FLAG_FETCH   = 1; // control: request a file
    constexpr uint32_t FLAG_END     = 2; // end-of-stream sentinel (size == 0)

    struct Packet {
        uint32_t sequence_number;
        uint32_t size;   // 0 = end-of-stream
        uint32_t flags;  // FLAG_DATA / FLAG_FETCH / FLAG_END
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