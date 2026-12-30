#include "thread_pool.h"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <iostream>
#include <mutex>
#include <thread>

namespace {

using Clock = std::chrono::steady_clock;

bool waitUntil(const std::function<bool()>& predicate,
               std::chrono::milliseconds timeout) {
    const auto deadline = Clock::now() + timeout;
    while (Clock::now() < deadline) {
        if (predicate()) {
            return true;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return predicate();
}

}  

int main() {
    // 第一部分：验证固定数量的工作线程、1024 的队列上限，以及队列满时
    // submit() 返回 false。用两个阻塞任务占住两个工作线程，确保队列长度精确。
    {
        ThreadPool pool(2);
        if (pool.workerCount() != 2) {
            std::cerr << "FAIL: workerCount() != 2\n";
            return 1;
        }

        std::mutex gate_mutex;
        std::condition_variable gate_cv;
        int started = 0;
        bool release = false;
        auto blocker = [&] {
            {
                std::lock_guard<std::mutex> lock(gate_mutex);
                ++started;
            }
            gate_cv.notify_all();
            std::unique_lock<std::mutex> lock(gate_mutex);
            gate_cv.wait(lock, [&] { return release; });
        };

        if (!pool.submit(blocker) || !pool.submit(blocker)) {
            std::cerr << "FAIL: could not submit blocker tasks\n";
            return 1;
        }
        {
            // 使用普通 wait 而不是 wait_for，可让 TSan 的互斥锁跟踪保持可靠；
            // 若实现有问题，由 CTest 的测试超时负责兜底。
            std::unique_lock<std::mutex> lock(gate_mutex);
            gate_cv.wait(lock, [&] { return started == 2; });
        }

        std::atomic<int> ran{0};
        for (std::size_t i = 0; i < ThreadPool::kMaxQueueSize; ++i) {
            if (!pool.submit([&ran] { ran.fetch_add(1); })) {
                std::cerr << "FAIL: queue rejected task #" << i
                          << " below capacity\n";
                return 1;
            }
        }
        if (ThreadPool::kMaxQueueSize != 1024) {
            std::cerr << "FAIL: queue capacity constant is not 1024\n";
            return 1;
        }
        if (pool.pendingTasks() != ThreadPool::kMaxQueueSize) {
            std::cerr << "FAIL: pendingTasks() does not report 1024\n";
            return 1;
        }
        if (pool.submit([&ran] { ran.fetch_add(1); })) {
            std::cerr << "FAIL: submit() accepted a task past the 1024 bound\n";
            return 1;
        }

        {
            std::lock_guard<std::mutex> lock(gate_mutex);
            release = true;
        }
        gate_cv.notify_all();
        if (!waitUntil([&ran] { return ran.load() == 1024; },
                       std::chrono::seconds(3))) {
            std::cerr << "FAIL: queued tasks did not finish, ran=" << ran.load()
                      << '\n';
            return 1;
        }
        pool.shutdown();
        if (pool.pendingTasks() != 0 || pool.submit([] {})) {
            std::cerr << "FAIL: pool accepted work after shutdown\n";
            return 1;
        }
        std::cout << "PASS: 2 workers, bounded queue accepts 1024 and rejects "
                     "the 1025th\n";
    }

    // 第二部分：shutdown() 必须等待已入队的任务完成，既不能丢弃它们，
    // 也不能留下仍在运行的工作线程。让一个工作线程被阻塞任务占住，
    // 队列里再放五个任务，然后调用 shutdown()。
    {
        ThreadPool pool(1);
        std::mutex gate_mutex;
        std::condition_variable gate_cv;
        bool started = false;
        bool release = false;
        auto blocker = [&] {
            {
                std::lock_guard<std::mutex> lock(gate_mutex);
                started = true;
            }
            gate_cv.notify_all();
            std::unique_lock<std::mutex> lock(gate_mutex);
            gate_cv.wait(lock, [&] { return release; });
        };

        if (!pool.submit(blocker)) {
            std::cerr << "FAIL: could not submit drain-test blocker\n";
            return 1;
        }
        {
            std::unique_lock<std::mutex> lock(gate_mutex);
            gate_cv.wait(lock, [&] { return started; });
        }

        std::atomic<int> completed{0};
        constexpr int kQueuedTasks = 5;
        for (int i = 0; i < kQueuedTasks; ++i) {
            if (!pool.submit([&completed] { completed.fetch_add(1); })) {
                std::cerr << "FAIL: could not queue drain-test task " << i
                          << '\n';
                return 1;
            }
        }

        std::atomic<bool> shutdown_returned{false};
        std::thread shutdown_thread([&pool, &shutdown_returned] {
            pool.shutdown();
            shutdown_returned.store(true);
        });
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
        if (shutdown_returned.load()) {
            std::cerr << "FAIL: shutdown returned while a worker was blocked\n";
            return 1;
        }
        if (pool.submit([] {})) {
            std::cerr << "FAIL: submit succeeded after shutdown started\n";
            return 1;
        }

        {
            std::lock_guard<std::mutex> lock(gate_mutex);
            release = true;
        }
        gate_cv.notify_all();
        shutdown_thread.join();

        if (!shutdown_returned.load() || completed.load() != kQueuedTasks ||
            pool.pendingTasks() != 0) {
            std::cerr << "FAIL: shutdown did not drain/join: completed="
                      << completed.load() << " pending=" << pool.pendingTasks()
                      << '\n';
            return 1;
        }
        std::cout << "PASS: shutdown drains all 5 queued tasks and joins its "
                     "worker\n";
    }

    std::cout << "ThreadPool unit tests passed.\n";
    return 0;
}
