#pragma once
#include <cstdint>
#include <queue>
#include <mutex>
#include <condition_variable>

namespace filevester {

    constexpr int CHUNK_SIZE = 8192;
    constexpr int QUEUE_MAX = 1000;

    struct Packet {
        uint32_t sequence_number;
        uint32_t size;
        char payload[CHUNK_SIZE];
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