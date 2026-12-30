#ifndef MY_SERVER_EPOLL_SERVER_H
#define MY_SERVER_EPOLL_SERVER_H

#include <memory>

struct ServerConfig {
    int port = 8888;
    int threads = 4;
    int idle_timeout_seconds = 30;
};

// epoll 服务器：公开接口保持稳定，具体实现封装在 Impl 中。
class EpollServer {
public:
    explicit EpollServer(ServerConfig config);
    ~EpollServer();

    EpollServer(const EpollServer&) = delete;
    EpollServer& operator=(const EpollServer&) = delete;

    int run();
    void requestStop() noexcept;

private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

#endif
