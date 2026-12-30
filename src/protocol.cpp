#include "protocol.h"

#include <cerrno>
#include <cstring>
#include <fcntl.h>
#include <stdexcept>
#include <sys/stat.h>
#include <unistd.h>
#include <utility>

namespace {

constexpr char kHelpText[] =
    "Commands:\n"
    "  PING                -> PONG\n"
    "  ECHO <msg>          -> ECHO <msg>\n"
    "  GET <file>          -> FILE <size>, then <size> raw bytes\n"
    "  HELP                -> this help\n"
    "  QUIT                -> BYE, then close\n";

ProtocolReply makeTextReply(std::string text, bool close_after = false) {
    ProtocolReply reply;
    reply.output = std::move(text);
    reply.close_after = close_after;
    return reply;
}

bool isSafeRelativePath(const std::string& path) {
    if (path.empty() || path.front() == '/' || path.back() == '/') {
        return false;
    }
    if (path.find('\\') != std::string::npos ||
        path.find("..") != std::string::npos ||
        path.find('\0') != std::string::npos) {
        return false;
    }

    std::size_t begin = 0;
    while (begin < path.size()) {
        const std::size_t slash = path.find('/', begin);
        const std::size_t end =
            (slash == std::string::npos) ? path.size() : slash;
        if (end == begin) {
            return false;  // 空路径分量，例如 "a//b"
        }
        if (end - begin == 1 && path[begin] == '.') {
            return false;  // "." 路径分量
        }
        if (slash == std::string::npos) {
            break;
        }
        begin = slash + 1;
    }
    return true;
}

}  

ProtocolReply::~ProtocolReply() {
    if (file_fd >= 0) {
        ::close(file_fd);
        file_fd = -1;
    }
}

ProtocolReply::ProtocolReply(ProtocolReply&& other) noexcept
    : output(std::move(other.output)),
      file_fd(other.file_fd),
      file_size(other.file_size),
      close_after(other.close_after) {
    other.file_fd = -1;
    other.file_size = 0;
    other.close_after = false;
}

ProtocolReply& ProtocolReply::operator=(ProtocolReply&& other) noexcept {
    if (this != &other) {
        if (file_fd >= 0) {
            ::close(file_fd);
        }
        output = std::move(other.output);
        file_fd = other.file_fd;
        file_size = other.file_size;
        close_after = other.close_after;

        other.file_fd = -1;
        other.file_size = 0;
        other.close_after = false;
    }
    return *this;
}

Protocol::Protocol(const std::string& public_dir) {
    public_dir_fd_ = ::open(
        public_dir.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
    if (public_dir_fd_ < 0) {
        throw std::runtime_error(
            "cannot open public directory '" + public_dir + "': " +
            std::strerror(errno));
    }
}

Protocol::~Protocol() {
    if (public_dir_fd_ >= 0) {
        ::close(public_dir_fd_);
        public_dir_fd_ = -1;
    }
}

ProtocolReply Protocol::handleLine(std::string line) const {
    if (!line.empty() && line.back() == '\r') {
        line.pop_back();
    }

    if (line == "PING") {
        return makeTextReply("PONG\n");
    }
    if (line == "HELP") {
        return makeTextReply(kHelpText);
    }
    if (line == "QUIT") {
        return makeTextReply("BYE\n", true);
    }
    if (line.rfind("ECHO ", 0) == 0 && line.size() > 5) {
        return makeTextReply("ECHO " + line.substr(5) + "\n");
    }

    // 缺少文件名的 "GET" 属于格式错误的 GET 命令，而不是未知命令。
    if (line == "GET" || line.rfind("GET ", 0) == 0) {
        if (line.size() <= 4) {
            return makeTextReply("ERR 404\n");
        }

        const std::string relative_path = line.substr(4);
        std::uint64_t file_size = 0;
        const int file_fd = openPublicFile(relative_path, file_size);
        if (file_fd < 0) {
            return makeTextReply("ERR 404\n");
        }

        ProtocolReply reply;
        reply.file_fd = file_fd;
        reply.file_size = file_size;
        // 如果此处分配内存时抛出异常，reply 的析构函数会关闭 file_fd。
        reply.output = "FILE " + std::to_string(file_size) + "\n";
        return reply;
    }

    // 这里还覆盖空行、大小写错误、PING/HELP/QUIT 带多余参数，
    // 以及 ECHO 缺少非空消息的情况。
    return makeTextReply("ERR unknown\n");
}

int Protocol::openPublicFile(const std::string& relative_path,
                             std::uint64_t& file_size) const {
    if (!isSafeRelativePath(relative_path)) {
        return -1;
    }

    int current = ::fcntl(public_dir_fd_, F_DUPFD_CLOEXEC, 0);
    if (current < 0) {
        return -1;
    }

    std::size_t begin = 0;
    while (begin < relative_path.size()) {
        const std::size_t slash = relative_path.find('/', begin);
        const bool last_component = (slash == std::string::npos);
        const std::size_t end = last_component ? relative_path.size() : slash;
        const std::string component = relative_path.substr(begin, end - begin);

        // 每一级分量都相对于上一级目录描述符打开，并带上 O_NOFOLLOW。
        // 中间分量必须是目录；最后一级由下面的 fstat 检查。
        int flags = O_RDONLY | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK;
        if (!last_component) {
            flags |= O_DIRECTORY;
        }

        const int next = ::openat(current, component.c_str(), flags);
        ::close(current);
        if (next < 0) {
            return -1;
        }
        current = next;

        if (last_component) {
            break;
        }
        begin = slash + 1;
    }

    struct stat info {};
    if (::fstat(current, &info) != 0 || !S_ISREG(info.st_mode) ||
        info.st_size < 0) {
        ::close(current);
        return -1;
    }

    file_size = static_cast<std::uint64_t>(info.st_size);
    return current;
}
