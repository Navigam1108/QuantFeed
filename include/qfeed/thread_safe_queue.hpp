// thread_safe_queue.hpp
// Bounded-or-unbounded FIFO with blocking consumers and an explicit
// shutdown signal so consumers can drain and exit cleanly.
//
// Design notes:
//   - push() never blocks.
//   - wait_and_pop() blocks on an empty queue and returns std::nullopt
//     once the queue has been shut down AND drained.
//   - try_pop() is the non-blocking sibling and is useful in unit tests.
//   - close() is idempotent and wakes every blocked consumer.
#pragma once

#include <condition_variable>
#include <cstddef>
#include <mutex>
#include <optional>
#include <queue>
#include <vector>

namespace qfeed {

template <typename T>
class ThreadSafeQueue {
public:
    ThreadSafeQueue() = default;
    ThreadSafeQueue(const ThreadSafeQueue&) = delete;
    ThreadSafeQueue& operator=(const ThreadSafeQueue&) = delete;

    // Append an item. Wakes exactly one waiting consumer.
    void push(T value) {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (closed_) return;
            queue_.push(std::move(value));
        }
        cv_.notify_one();
    }

    // Non-blocking pop. Returns std::nullopt if empty.
    std::optional<T> try_pop() {
        std::lock_guard<std::mutex> lock(mutex_);
        if (queue_.empty()) return std::nullopt;
        T value = std::move(queue_.front());
        queue_.pop();
        return value;
    }

    // Drain all available items into a vector (single lock).
    std::vector<T> try_pop_all() {
        std::lock_guard<std::mutex> lock(mutex_);
        std::vector<T> out;
        out.reserve(queue_.size());
        while (!queue_.empty()) {
            out.push_back(std::move(queue_.front()));
            queue_.pop();
        }
        return out;
    }

    // Block until an item is available OR the queue is closed and drained.
    std::optional<T> wait_and_pop() {
        std::unique_lock<std::mutex> lock(mutex_);
        cv_.wait(lock, [this] { return !queue_.empty() || closed_; });
        if (queue_.empty()) {
            return std::nullopt;  // closed and drained
        }
        T value = std::move(queue_.front());
        queue_.pop();
        return value;
    }

    // After close(), push() is a no-op and wait_and_pop() returns nullopt
    // once the queue drains. Idempotent.
    void close() {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            closed_ = true;
        }
        cv_.notify_all();
    }

    bool is_closed() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return closed_;
    }

    std::size_t size() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return queue_.size();
    }

private:
    mutable std::mutex      mutex_;
    std::condition_variable cv_;
    std::queue<T>           queue_;
    bool                    closed_{false};
};

}  // namespace qfeed
