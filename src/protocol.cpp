#include "filevester/protocol.h"

namespace filevester {

    void ThreadSafeQueue::push(const Packet& item) {
        std::unique_lock<std::mutex> lock(mutex);
        cond_var.wait(lock, [this]() { return queue.size() < QUEUE_MAX; });
        queue.push(item);
        lock.unlock();
        cond_var.notify_one();
    }

    bool ThreadSafeQueue::pop(Packet& item) {
        std::unique_lock<std::mutex> lock(mutex);
        cond_var.wait(lock, [this]() { return !queue.empty(); });
        item = queue.front();
        queue.pop();
        lock.unlock();
        cond_var.notify_one();
        return true;
    }

} // namespace filevester