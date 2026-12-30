#include "thread_pool.h"

#include <stdexcept>
#include <utility>

ThreadPool::ThreadPool(std::size_t worker_count) {
    if (worker_count == 0) {
        throw std::invalid_argument("ThreadPool requires at least one worker");
    }

    workers_.reserve(worker_count);
    try {
        for (std::size_t i = 0; i < worker_count; ++i) {
            workers_.emplace_back(&ThreadPool::workerLoop, this);
        }
    } catch (...) {
        {
            std::lock_guard<std::mutex> lock(queue_mutex_);
            stopping_.store(true);
        }
        queue_cv_.notify_all();
        for (std::thread& worker : workers_) {
            if (worker.joinable()) {
                worker.join();
            }
        }
        throw;
    }
}

ThreadPool::~ThreadPool() {
    shutdown();
}

bool ThreadPool::submit(std::function<void()> task) {
    if (!task) {
        return false;
    }

    {
        std::lock_guard<std::mutex> lock(queue_mutex_);
        if (stopping_.load() || tasks_.size() >= kMaxQueueSize) {
            return false;
        }
        tasks_.push(std::move(task));
    }
    queue_cv_.notify_one();
    return true;
}

void ThreadPool::shutdown() {
    {
        std::lock_guard<std::mutex> lock(queue_mutex_);
        stopping_.store(true);
    }
    queue_cv_.notify_all();

    for (std::thread& worker : workers_) {
        if (worker.joinable()) {
            worker.join();
        }
    }
}

std::size_t ThreadPool::pendingTasks() const {
    std::lock_guard<std::mutex> lock(queue_mutex_);
    return tasks_.size();
}

std::size_t ThreadPool::workerCount() const noexcept {
    return workers_.size();
}

void ThreadPool::workerLoop() {
    for (;;) {
        std::function<void()> task;
        {
            std::unique_lock<std::mutex> lock(queue_mutex_);
            queue_cv_.wait(lock, [this] {
                return stopping_.load() || !tasks_.empty();
            });

            if (tasks_.empty()) {
                if (stopping_.load()) {
                    return;
                }
                continue;
            }

            // 即使 stopping_ 已变为 true，也要继续取任务，直到队列为空：
            // shutdown() 会先排空已接收的任务，再等待工作线程退出。
            task = std::move(tasks_.front());
            tasks_.pop();
        }

        // 单个任务抛出异常绝不能终止工作线程，进而拖垮整个进程。
        // 服务器任务自身会捕获协议处理异常并仍然投递完成项，避免连接一直停留在“处理中”状态。
        try {
            task();
        } catch (...) {
        }
    }
}
