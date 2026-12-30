# my-server

一个 Linux C++17 多线程 TCP 行协议服务器。网络层采用 epoll（level-triggered）+ 非阻塞 socket + `sendfile` + `timerfd`，解析层采用 固定大小线程池 + 互斥锁保护的完成队列。项目依赖 Linux 系统 API 与 C++17 标准库，不需要任何第三方库。



## 1. 功能与评分点

| 评分项 | 实现位置与做法 |
| --- | --- |
| 第 1 项：Linux/UNIX 下可编译运行 | CMake + C++17；仅使用 epoll、timerfd、accept4、sendfile、openat 等 Linux 系统调用 |
| 第 2 项：多线程 | 1 个 epoll 主线程 + `--threads` 个固定 worker（默认 4）；集成测试读取 `/proc/<pid>/task` 验证 |
| 第 4 项：非阻塞同步网络代码 | listen socket 非阻塞，`accept4(..., SOCK_NONBLOCK)`；主线程 `recv`/`send`/`sendfile` 遇到 `EAGAIN` 立即返回并等待下一次 epoll 事件 |
| 第 7 项：互斥锁 | `ThreadPool` 的任务队列由 `queue_mutex_` 保护；完成队列由 `completion_mutex_` 保护 |
| 第 8 项：条件变量 | `ThreadPool` 的 worker 在 `queue_cv_` 上等待；`stopping_` 与队列非空共同作为唤醒条件 |
| 第 9 项：线程池 | 固定 worker 数；任务队列上限 1024；`submit()` 返回 `bool`；`shutdown()` 停止接收新任务、排空队列并 `join` |
| 第 12 项：定时器空闲清理 | `timerfd` 每 250 ms 触发扫描；超过 `idle_timeout` 无活动则关闭连接并打印 `[idle] close fd N` |
| 第 15 项：sendfile 零拷贝下载 | 先发送 `FILE <size>\n`，再循环 `sendfile()` 发送正文；维护 `file_offset` 与 `file_remaining`，`EAGAIN` 后由 `EPOLLOUT` 续发 |
| 第 16 项：epoll I/O 多路复用 | 主循环统一处理 listen fd、timerfd、客户端 `EPOLLIN` / `EPOLLOUT` / `EPOLLRDHUP` 以及错误/挂断事件 |

## 2. 目录结构

```text
my-server/
├── CMakeLists.txt
├── README.md
├── .gitignore
├── include/
│   ├── epoll_server.h
│   ├── protocol.h
│   └── thread_pool.h
├── src/
│   ├── main.cpp
│   ├── epoll_server.cpp
│   ├── protocol.cpp
│   └── thread_pool.cpp
├── public/
│   └── hello.txt
└── tests/
    ├── integration_test.py
    └── thread_pool_test.cpp
```

构建后会生成 `build/my-server`（服务器）和 `build/thread_pool_test`（单元测试）。

## 3. 架构与线程职责

```text
                         ┌──────────────────────────────────────┐
   TCP clients ────────► │ 主线程：唯一接触 socket / 文件发送     │
                         │ epoll_wait(..., 20ms)                 │
                         │  ├─ listen fd ─► accept4 ─► epoll ADD │
                         │  ├─ timerfd (250ms) ─► 空闲扫描        │
                         │  ├─ EPOLLIN/RDHUP ─► recv              │
                         │  ├─ EPOLLOUT ─► send / sendfile        │
                         │  └─ 每轮 drain 完成队列 ─► 发送响应    │
                         └───────────┬──────────────────────────┘
                                     │ submit(id, line)，队列上限 1024
                                     ▼
                         ┌──────────────────────────────────────┐
                         │ 固定 worker 线程池                    │
                         │ 只调用 Protocol::handleLine()         │
                         │ 解析命令 / 校验并 openat public 文件   │
                         └───────────┬──────────────────────────┘
                                     │ mutex 保护的完成队列
                                     ▼
                         Completion{connection_id, ProtocolReply}
                         （file_fd 的所有权随回复交回主线程）
```

关键不变量：

1. **主线程独占连接状态**：`Connection`、其 socket fd、`file_fd` 只由主线程访问；worker 只收到 `connection_id` 和一条不可变请求行，不执行任何 `recv`/`send`/`sendfile`/`epoll_ctl`。
2. **完成队列**：worker 把 `ProtocolReply` 放入 `completion_mutex_` 保护的 `std::deque`。主线程每轮 `epoll_wait` 后交换出整个队列并处理。当前版本使用 20 ms 的 `epoll_wait` 超时轮询完成队列，已经比任务要求的 500 ms 更快；后续可以在 `submit` 时写入 eventfd，把主循环改为事件通知。
3. **每连接串行、连接间并发**：同一连接同时最多只有一个在途解析任务，只有上一条响应完全发送（或已关闭）后才提交下一条完整请求。因此同一 `recv` 中的多条请求也严格按输入顺序回复。不同连接的任务可由不同 worker 并行处理。
4. **`sendfile` 所有权**：worker 打开文件后把 fd 放入 `ProtocolReply`（RAII，析构时关闭）。主线程在 `drainCompletions()` 中把 fd 移入 `Connection`，后续只由主线程发送和关闭。客户端提前断开或空闲超时时，尚未领取的回复被丢弃，其析构函数关闭 fd；已经领取的 fd 由 `closeConnection()` 中的 `closeFile()` 关闭。
5. **唯一标识**：每个连接分配单调递增的 `connection_id`，作为 `epoll_event.data.u64` 与完成队列的标识；不使用裸 fd 作为回调标识，避免 fd 复用导致陈旧事件误操作新连接。

### 3.1 sendfile 与 EPOLLOUT

`flushOutput()` 先发送文本部分（`PONG`、`ECHO`、`HELP`、`ERR` 或 `FILE <size>` 头部），再循环发送文件正文：

- 成功时：`sendfile()` 通过 `&file_offset` 自动推进偏移，同时 `file_remaining -= n`；
- 返回 `EAGAIN`/`EWOULDBLOCK`：保持 `file_offset`、`file_remaining` 和 `file_fd` 不变，返回 `kWouldBlock`；此前 `updateInterest()` 已设置 `EPOLLOUT`，下一次可写事件会从断点续发；
- 发送完剩余字节：立即 `closeFile()`；零字节文件在文本头部发送完成后也会经过 `closeFile()`；
- 返回错误、`EPIPE`/`ECONNRESET`，或文件被截短导致 `sendfile()` 返回 0：立即关闭连接，`closeConnection()` 无条件关闭 `file_fd` 与客户端 fd；
- 整个进程忽略 `SIGPIPE`，`send()` 同时使用 `MSG_NOSIGNAL` 作额外保护。

### 3.2 timerfd 空闲清理

- 使用 `timerfd_create(CLOCK_MONOTONIC, TFD_NONBLOCK | TFD_CLOEXEC)` 和周期 250 ms 的 `timerfd`。
- 每个连接用 `std::chrono::steady_clock::time_point last_active` 记录最近活动时间。
- `last_active` 在以下时机刷新：接受连接时、每次 `recv()` 有进展时、每次 `send()` / `sendfile()` 有进展时、worker 回复交回主线程并开始发送时。
- 每次 timerfd 到期，主线程执行 `now - last_active >= idle_timeout` 扫描；命中后先打印 `[idle] close fd N`（`std::flush`），再关闭连接并释放 `file_fd`。
- 由于 250 ms 扫描一次，实际关闭时间位于 `idle_timeout` 到 `idle_timeout + 0.25s` 之间（调度延迟除外）。例如 `--idle-timeout 5` 实测约 5.17–5.25 秒。
- 该清理完全基于 timerfd，不依赖 `SO_RCVTIMEO`、`alarm()` 或 `epoll_wait` 的阻塞时长；主循环的 20 ms 超时只用于轮询完成队列。



## 4. 行协议

- 客户端发送以单个 `\n` 分隔的 ASCII/字节行；每行末尾可选一个 `\r`，协议在解析前去掉这个尾部 `\r`（因此 LF 与 CRLF 均可）。
- 命令区分大小写；不会裁剪行首尾空格（`ECHO` 只去掉命令名后的**一个**空格，其余内容原样回显，包含连续/前后空格）。
- 除 `GET` 成功响应外，每个回复都是单行文本，并以 `\n` 结束。

| 请求行 | 回复 | 说明 |
| --- | --- | --- |
| `PING` | `PONG\n` | 必须恰好是 `PING`；`PING extra` 视为未知命令 |
| `ECHO <msg>` | `ECHO <msg>\n` | `<msg>` 需非空，保留内部和首尾空格 |
| `GET <file>` | `FILE <size>\n` + 恰好 `<size>` 字节正文 | 文件来自 `public/`；错误见下 |
| `HELP` | 下文的 6 行帮助文本 | 连接保持打开 |
| `QUIT` | `BYE\n` | 回复全部发送后关闭连接；之后输入的行被忽略 |
| 其他（含空行、未知命令、`ECHO` 无消息、`PING` 带参数等） | `ERR unknown\n` | 连接保持打开 |

`HELP` 的完整响应（6 行，每行以 `\n` 结尾）：

```text
Commands:
  PING                -> PONG
  ECHO <msg>          -> ECHO <msg>
  GET <file>          -> FILE <size>, then <size> raw bytes
  HELP                -> this help
  QUIT                -> BYE, then close
```

### 4.1 GET 文件规则

`public/` 相对于**启动服务器时的工作目录**打开一次（因此请从项目根目录启动，或先 `cd /home/dev/my-server`）。服务器启动时用 `O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC` 打开它；如果 `public` 不可用或是符号链接，启动失败并输出原因。

`GET <file>` 的路径解析规则：

- 允许 `public/` 下的普通子目录路径，例如 `GET assets/demo.txt`；
- 拒绝空路径、空路径组件（`a//b`）、`.` 组件、包含 `..` 的路径、绝对路径（以 `/` 开头）、反斜杠 `\`、NUL 字节和目录本身；
- 逐组件使用 `openat(dirfd, component, ..., O_NOFOLLOW)`：中间目录必须是目录，末级必须是 `S_ISREG` 普通文件；任一级是符号链接都会被拒绝；
- 末级打开使用 `O_NONBLOCK`，配合 `fstat()` 检查，避免极端竞态下阻塞在非普通文件上；
- 所有打开失败、非法路径、非普通文件、缺失文件统一回复 `ERR 404\n`，不向客户端泄露具体原因。

没有进行 URL 解码（本协议不是 HTTP）；`%2e%2e` 只是普通文件名，不会变成路径穿越。`isSafeRelativePath()` 还会拒绝任何包含连续两个点的文件名（例如 `a..b.txt`），这是比最低要求更严格的保守策略。

## 5. 构建与运行

环境要求：Linux（含 WSL2），支持 epoll、timerfd、accept4、`sendfile`、`openat` 的 glibc；CMake ≥ 3.16；支持 C++17 的 GCC/Clang；POSIX 线程。

```bash
cd /home/dev/my-server
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j"$(nproc)"
./build/my-server --port 8889 --threads 4 --idle-timeout 5
```

`CMakeLists.txt` 使用 C++17，链接 `Threads::Threads`，并开启 `-Wall -Wextra -Wpedantic`。默认启动入口会在标准输出打印：

```text
[server] listening on port 8889 (threads=4, idle_timeout=5s)
```

### 命令行参数

| 参数 | 默认值 | 取值范围 | 含义 |
| --- | --- | --- | --- |
| `--port <n>` | 8888 | 1–65535 | TCP 监听端口（绑定 `INADDR_ANY`） |
| `--threads <n>` | 4 | 1–256 | 固定 worker 线程数（主线程之外的线程） |
| `--idle-timeout <秒>` | 30 | 1–86400 | 空闲多久后清理连接 |
| `-h`, `--help` | — | — | 打印用法并退出 |

同时支持 `--port=8889`、`--threads=4`、`--idle-timeout=5` 形式。非法整数、未知参数、越界值返回退出码 2 并打印用法；绑定失败、`public/` 不存在等启动错误返回退出码 1。

`SIGINT` / `SIGTERM` 触发优雅停止：退出 epoll 循环，`ThreadPool::shutdown()` 排空并 `join`，关闭所有客户端、文件 fd 与控制 fd 后退出（退出码 0）。重复的 `shutdown()` 是幂等的。

## 6. 验证

### 6.1 线程池单元测试

```bash
ctest --test-dir build --output-on-failure -V
# 或：./build/thread_pool_test
```

覆盖：

- 2 个固定 worker；占住 worker 后任务队列恰好接收 1024 个任务，第 1025 个 `submit()` 返回 `false`，`pendingTasks() == 1024`；
- 释放 worker 后 1024 个任务全部执行，`shutdown()` 后 `pendingTasks() == 0`，再提交返回 `false`；
- 1 个 worker 被阻塞任务占用、队列中已有 5 个任务时调用 `shutdown()`：它阻塞等待直到 5 个队列任务全部执行并 `join` 完成，而不是丢弃任务或提前返回。





