#ifndef MY_SERVER_THREAD_POOL_H
#define MY_SERVER_THREAD_POOL_H

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <functional>
#include <mutex>
#include <queue>
#include <thread>
#include <vector>


class ThreadPool {
public:
    static constexpr std::size_t kMaxQueueSize = 1024;

    explicit ThreadPool(std::size_t worker_count);
    ~ThreadPool();

    ThreadPool(const ThreadPool&) = delete;
    ThreadPool& operator=(const ThreadPool&) = delete;

    bool submit(std::function<void()> task);
    void shutdown();

    std::size_t pendingTasks() const;
    std::size_t workerCount() const noexcept;

private:
    void workerLoop();

    mutable std::mutex queue_mutex_;
    std::condition_variable queue_cv_;
    std::queue<std::function<void()>> tasks_;
    std::vector<std::thread> workers_;
    std::atomic<bool> stopping_{false};
};

#endif
