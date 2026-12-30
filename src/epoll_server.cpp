#include "epoll_server.h"
#include "protocol.h"
#include "thread_pool.h"

#include <algorithm>
#include <arpa/inet.h>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <cstring>
#include <fcntl.h>
#include <iostream>
#include <memory>
#include <mutex>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <queue>
#include <string>
#include <sys/epoll.h>
#include <sys/sendfile.h>
#include <sys/socket.h>
#include <sys/timerfd.h>
#include <unistd.h>
#include <unordered_map>
#include <utility>
#include <vector>

namespace {

using Clock = std::chrono::steady_clock;

constexpr std::uint64_t kListenToken = 0;
constexpr std::uint64_t kTimerToken = 1;
constexpr std::uint64_t kFirstConnectionId = 2;

constexpr int kMaxEpollEvents = 64;
constexpr int kWaitTimeoutMs = 20;
constexpr int kIdleScanIntervalMs = 250;
constexpr std::uint64_t kMaxSendfileChunk = 1ULL << 30;

volatile std::sig_atomic_t g_stop_requested = 0;

extern "C" void handle_stop_signal(int /*信号编号*/) {
    g_stop_requested = 1;
}

void install_signal_handlers() {
    std::signal(SIGPIPE, SIG_IGN);
    std::signal(SIGINT, handle_stop_signal);
    std::signal(SIGTERM, handle_stop_signal);
}

struct Connection {
    Connection(int socket_fd, std::uint64_t connection_id,
               Clock::time_point now)
        : fd(socket_fd), id(connection_id), last_active(now) {}

    int fd = -1;
    std::uint64_t id = 0;
    std::string in;
    std::string out;
    int file_fd = -1;
    off_t file_offset = 0;
    std::uint64_t file_remaining = 0;
    bool in_flight = false;
    bool close_after_write = false;
    bool read_eof = false;
    Clock::time_point last_active;
};

void close_file(Connection& connection) noexcept {
    if (connection.file_fd >= 0) {
        ::close(connection.file_fd);
        connection.file_fd = -1;
    }
    connection.file_offset = 0;
    connection.file_remaining = 0;
}

bool has_pending_output(const Connection& connection) noexcept {
    return !connection.out.empty() || connection.file_fd >= 0;
}

}  

struct EpollServer::Impl {
    ServerConfig opt;
    Protocol protocol;
    ThreadPool pool;

    int listen_fd = -1;
    int epoll_fd = -1;
    int timer_fd = -1;
    std::uint64_t next_connection_id = kFirstConnectionId;

    // 连接以唯一 id 为键；epoll 事件和完成项也携带 id，避免 fd 复用后串线。
    std::unordered_map<std::uint64_t, std::unique_ptr<Connection>> conns;

    std::mutex q_mtx;
    std::queue<std::pair<std::uint64_t, ProtocolReply>> completions;

    std::atomic<bool> stop_requested{false};
    bool cleaned = false;

    explicit Impl(ServerConfig options)
        : opt(options),
          protocol("public"),
          pool(static_cast<std::size_t>(options.threads)) {}

    ~Impl() {
        cleanup();
    }

    void request_stop() noexcept {
        stop_requested.store(true);
    }

    bool stopping() const noexcept {
        return stop_requested.load() || g_stop_requested != 0;
    }

    int create_listener() {
        const int fd = ::socket(
            AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
        if (fd < 0) {
            return -1;
        }

        const int reuse_address = 1;
        ::setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &reuse_address,
                     sizeof(reuse_address));

        sockaddr_in address {};
        address.sin_family = AF_INET;
        address.sin_addr.s_addr = htonl(INADDR_ANY);
        address.sin_port = htons(static_cast<std::uint16_t>(opt.port));
        if (::bind(fd, reinterpret_cast<const sockaddr*>(&address),
                   sizeof(address)) < 0 ||
            ::listen(fd, SOMAXCONN) < 0) {
            ::close(fd);
            return -1;
        }
        return fd;
    }

    int create_timer() {
        const int fd = ::timerfd_create(
            CLOCK_MONOTONIC, TFD_NONBLOCK | TFD_CLOEXEC);
        if (fd < 0) {
            return -1;
        }

        itimerspec timer_spec {};
        timer_spec.it_interval.tv_nsec =
            static_cast<long>(kIdleScanIntervalMs) * 1000000L;
        timer_spec.it_value = timer_spec.it_interval;
        if (::timerfd_settime(fd, 0, &timer_spec, nullptr) < 0) {
            ::close(fd);
            return -1;
        }
        return fd;
    }

    bool add_epoll(std::uint64_t token, int fd, std::uint32_t events) {
        epoll_event event {};
        event.events = events;
        event.data.u64 = token;
        return ::epoll_ctl(epoll_fd, EPOLL_CTL_ADD, fd, &event) == 0;
    }

    bool add_client_epoll(Connection& connection) {
        epoll_event event {};
        event.events = EPOLLIN | EPOLLRDHUP;
        event.data.u64 = connection.id;
        return ::epoll_ctl(epoll_fd, EPOLL_CTL_ADD, connection.fd, &event) == 0;
    }

    void close_conn(std::uint64_t id) {
        auto it = conns.find(id);
        if (it == conns.end()) {
            return;
        }
        Connection& connection = *it->second;
        if (epoll_fd >= 0) {
            (void)::epoll_ctl(epoll_fd, EPOLL_CTL_DEL, connection.fd, nullptr);
        }
        close_file(connection);
        ::close(connection.fd);
        conns.erase(it);
    }

    void update_interest(Connection& connection) {
        std::uint32_t events = 0;
        // 待解析数据超过一行上限时暂时停止读取，等 drive() 消费后再恢复。
        if (!connection.read_eof &&
            connection.in.size() <= Protocol::kMaxLineBytes) {
            events |= EPOLLIN | EPOLLRDHUP;
        }
        if (has_pending_output(connection)) {
            events |= EPOLLOUT;
        }

        epoll_event event {};
        event.events = events;
        event.data.u64 = connection.id;
        if (::epoll_ctl(epoll_fd, EPOLL_CTL_MOD, connection.fd, &event) < 0) {
            std::cerr << "[error] epoll_ctl(MOD) failed for fd "
                      << connection.fd << ": " << std::strerror(errno) << '\n'
                      << std::flush;
            const std::uint64_t id = connection.id;
            close_conn(id);
        }
    }

    void accept_all() {
        for (;;) {
            const int cfd = ::accept4(
                listen_fd, nullptr, nullptr, SOCK_NONBLOCK | SOCK_CLOEXEC);
            if (cfd < 0) {
                if (errno == EINTR || errno == ECONNABORTED) {
                    continue;
                }
                if (errno != EAGAIN && errno != EWOULDBLOCK) {
                    std::cerr << "[error] accept4: " << std::strerror(errno)
                              << '\n' << std::flush;
                }
                break;
            }

            const int no_delay = 1;
            if (::setsockopt(cfd, IPPROTO_TCP, TCP_NODELAY, &no_delay,
                             sizeof(no_delay)) < 0) {
                ::close(cfd);
                continue;
            }

            const std::uint64_t id = next_connection_id++;
            if (next_connection_id < kFirstConnectionId) {
                next_connection_id = kFirstConnectionId;  // 防止编号回绕
            }

            auto inserted = conns.emplace(
                id, std::make_unique<Connection>(cfd, id, Clock::now()));
            if (!inserted.second ||
                !add_client_epoll(*inserted.first->second)) {
                if (inserted.second) {
                    conns.erase(inserted.first);
                }
                ::close(cfd);
            }
        }
    }

    void handle_client(std::uint64_t id) {
        auto it = conns.find(id);
        if (it == conns.end()) {
            return;
        }
        Connection& connection = *it->second;
        char buffer[16 * 1024];

        while (!connection.read_eof) {
            if (connection.in.size() > Protocol::kMaxLineBytes) {
                break;
            }
            const ssize_t received =
                ::recv(connection.fd, buffer, sizeof(buffer), 0);
            if (received > 0) {
                connection.in.append(buffer,
                                     static_cast<std::size_t>(received));
                connection.last_active = Clock::now();
                continue;
            }
            if (received == 0) {
                // 对端只关闭了写方向；已缓冲的完整请求仍要继续回答。
                connection.read_eof = true;
                break;
            }
            if (errno == EINTR) {
                continue;
            }
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                break;
            }
            close_conn(connection.id);
            return;
        }
        drive(id);
    }

    bool submit_parse(std::uint64_t id, std::string line) {
        auto task = [this, id, line = std::move(line)]() mutable {
            ProtocolReply reply = protocol.handleLine(std::move(line));
            std::lock_guard<std::mutex> lock(q_mtx);
            completions.push({id, std::move(reply)});
        };
        return pool.submit(std::move(task));
    }

    void drain_completions() {
        std::queue<std::pair<std::uint64_t, ProtocolReply>> local;
        {
            std::lock_guard<std::mutex> lock(q_mtx);
            std::swap(local, completions);
        }

        while (!local.empty()) {
            auto item = std::move(local.front());
            local.pop();

            auto it = conns.find(item.first);
            if (it == conns.end()) {
                continue;  // 回复析构时会关闭已断开连接的文件 fd
            }
            Connection& connection = *it->second;
            if (!connection.in_flight) {
                continue;
            }

            ProtocolReply& reply = item.second;
            connection.in_flight = false;
            close_file(connection);
            connection.out = std::move(reply.output);
            connection.close_after_write = reply.close_after;
            if (reply.file_fd >= 0) {
                connection.file_fd = reply.file_fd;
                reply.file_fd = -1;  // 所有权移交给连接
                connection.file_offset = 0;
                connection.file_remaining = reply.file_size;
            }
            connection.last_active = Clock::now();
        }
    }

    void drive(std::uint64_t id) {
        // 推进当前连接：发送已有回复，或在空闲时提交下一条请求。
        for (;;) {
            auto it = conns.find(id);
            if (it == conns.end()) {
                return;
            }
            Connection& connection = *it->second;

            while (!connection.out.empty()) {
                const ssize_t sent =
                    ::send(connection.fd, connection.out.data(),
                           connection.out.size(), MSG_NOSIGNAL);
                if (sent > 0) {
                    connection.out.erase(
                        0, static_cast<std::size_t>(sent));
                    connection.last_active = Clock::now();
                    continue;
                }
                if (sent < 0 && errno == EINTR) {
                    continue;
                }
                if (sent < 0 &&
                    (errno == EAGAIN || errno == EWOULDBLOCK)) {
                    break;
                }
                close_conn(id);
                return;
            }

            if (connection.out.empty() && connection.file_fd >= 0) {
                while (connection.file_remaining > 0) {
                    const std::uint64_t chunk = std::min<std::uint64_t>(
                        connection.file_remaining, kMaxSendfileChunk);
                    const ssize_t sent =
                        ::sendfile(connection.fd, connection.file_fd,
                                   &connection.file_offset,
                                   static_cast<std::size_t>(chunk));
                    if (sent > 0) {
                        connection.file_remaining -=
                            static_cast<std::uint64_t>(sent);
                        connection.last_active = Clock::now();
                        continue;
                    }
                    if (sent < 0 && errno == EINTR) {
                        continue;
                    }
                    if (sent < 0 &&
                        (errno == EAGAIN || errno == EWOULDBLOCK)) {
                        break;
                    }
                    // 包括 sendfile 返回 0（文件被截短）在内的失败路径。
                    close_conn(id);
                    return;
                }
            }

            // 零字节文件不会进入上面的 sendfile 循环，这里统一收尾。
            if (connection.file_fd >= 0 &&
                connection.file_remaining == 0) {
                close_file(connection);
            }

            if (connection.close_after_write && connection.out.empty() &&
                connection.file_fd < 0) {
                close_conn(id);
                return;
            }

            if (has_pending_output(connection)) {
                // EAGAIN：保留当前偏移和剩余长度，等待下一次 EPOLLOUT。
                update_interest(connection);
                return;
            }
            if (connection.in_flight) {
                update_interest(connection);
                return;
            }

            const std::size_t newline = connection.in.find('\n');
            if (newline != std::string::npos) {
                if (newline > Protocol::kMaxLineBytes) {
                    connection.in.clear();
                    connection.out = "ERR line too long\n";
                    connection.close_after_write = true;
                    continue;
                }

                // 提交成功后才删除输入行；队列满时保留该行，下一轮重试。
                std::string line = connection.in.substr(0, newline);
                connection.in_flight = true;
                if (!submit_parse(id, std::move(line))) {
                    connection.in_flight = false;
                    update_interest(connection);
                    return;
                }
                connection.in.erase(0, newline + 1);
                update_interest(connection);
                return;
            }

            if (connection.in.size() > Protocol::kMaxLineBytes) {
                connection.in.clear();
                connection.out = "ERR line too long\n";
                connection.close_after_write = true;
                continue;
            }

            if (connection.read_eof) {
                close_conn(id);
                return;
            }
            update_interest(connection);
            return;
        }
    }

    void check_idle() {
        const auto now = Clock::now();
        const auto timeout = std::chrono::seconds(opt.idle_timeout_seconds);
        std::vector<std::uint64_t> dead;

        for (const auto& entry : conns) {
            if (now - entry.second->last_active >= timeout) {
                dead.push_back(entry.first);
            }
        }
        for (const std::uint64_t id : dead) {
            auto it = conns.find(id);
            if (it == conns.end()) {
                continue;
            }
            const int fd = it->second->fd;
            std::cout << "[idle] close fd " << fd << '\n' << std::flush;
            close_conn(id);
        }
    }

    void handle_timer() {
        std::uint64_t expirations = 0;
        while (::read(timer_fd, &expirations, sizeof(expirations)) > 0) {
        }
        check_idle();
    }

    void cleanup() {
        if (cleaned) {
            return;
        }
        cleaned = true;

        // 必须先等 worker 全部退出，之后才能安全销毁完成队列和连接。
        pool.shutdown();
        std::queue<std::pair<std::uint64_t, ProtocolReply>> pending;
        {
            std::lock_guard<std::mutex> lock(q_mtx);
            std::swap(pending, completions);
        }

        for (auto& entry : conns) {
            close_file(*entry.second);
            ::close(entry.second->fd);
        }
        conns.clear();
        if (timer_fd >= 0) {
            ::close(timer_fd);
            timer_fd = -1;
        }
        if (epoll_fd >= 0) {
            ::close(epoll_fd);
            epoll_fd = -1;
        }
        if (listen_fd >= 0) {
            ::close(listen_fd);
            listen_fd = -1;
        }
    }

    int run() {
        g_stop_requested = 0;
        install_signal_handlers();

        listen_fd = create_listener();
        if (listen_fd < 0) {
            std::cerr << "[error] listen: " << std::strerror(errno) << '\n'
                      << std::flush;
            cleanup();
            return 1;
        }

        epoll_fd = ::epoll_create1(EPOLL_CLOEXEC);
        timer_fd = create_timer();
        if (epoll_fd < 0 || timer_fd < 0) {
            std::cerr << "[error] epoll/timer: " << std::strerror(errno) << '\n'
                      << std::flush;
            cleanup();
            return 1;
        }
        if (!add_epoll(kListenToken, listen_fd, EPOLLIN) ||
            !add_epoll(kTimerToken, timer_fd, EPOLLIN)) {
            std::cerr << "[error] epoll_ctl: " << std::strerror(errno) << '\n'
                      << std::flush;
            cleanup();
            return 1;
        }

        std::cout << "[server] listening on port " << opt.port
                  << " (threads=" << opt.threads
                  << ", idle_timeout=" << opt.idle_timeout_seconds << "s)\n"
                  << std::flush;

        int exit_code = 0;
        epoll_event events[kMaxEpollEvents];
        while (!stopping()) {
            // 20 毫秒超时用于轮询完成队列；空闲清理由 timerfd 驱动。
            const int ready = ::epoll_wait(
                epoll_fd, events, kMaxEpollEvents, kWaitTimeoutMs);
            if (ready < 0) {
                if (errno == EINTR) {
                    continue;
                }
                std::cerr << "[error] epoll_wait: " << std::strerror(errno)
                          << '\n' << std::flush;
                exit_code = 1;
                break;
            }

            for (int i = 0; i < ready; ++i) {
                const std::uint64_t token = events[i].data.u64;
                const std::uint32_t event_mask = events[i].events;

                if (token == kListenToken) {
                    accept_all();
                    continue;
                }
                if (token == kTimerToken) {
                    handle_timer();
                    continue;
                }
                if (conns.find(token) == conns.end()) {
                    continue;  // 已关闭连接的陈旧事件
                }
                if ((event_mask & (EPOLLERR | EPOLLHUP)) != 0) {
                    close_conn(token);
                    continue;
                }
                if ((event_mask & (EPOLLIN | EPOLLRDHUP)) != 0) {
                    handle_client(token);
                }
                if (conns.find(token) != conns.end() &&
                    (event_mask & EPOLLOUT) != 0) {
                    drive(token);
                }
            }

            drain_completions();
            // 完成项可能使连接可以继续发送或提交下一条请求。
            std::vector<std::uint64_t> ids;
            ids.reserve(conns.size());
            for (const auto& entry : conns) {
                ids.push_back(entry.first);
            }
            for (const std::uint64_t id : ids) {
                if (conns.find(id) != conns.end()) {
                    drive(id);
                }
            }
        }

        cleanup();
        return exit_code;
    }
};

EpollServer::EpollServer(ServerConfig config)
    : impl_(std::make_unique<Impl>(config)) {}

EpollServer::~EpollServer() = default;

int EpollServer::run() {
    return impl_->run();
}

void EpollServer::requestStop() noexcept {
    if (impl_) {
        impl_->request_stop();
    }
}
