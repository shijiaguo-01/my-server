#ifndef MY_SERVER_PROTOCOL_H
#define MY_SERVER_PROTOCOL_H

#include <cstddef>
#include <cstdint>
#include <string>


struct ProtocolReply {
    std::string output;
    int file_fd = -1;
    std::uint64_t file_size = 0;
    bool close_after = false;

    ProtocolReply() = default;
    ~ProtocolReply();

    ProtocolReply(const ProtocolReply&) = delete;
    ProtocolReply& operator=(const ProtocolReply&) = delete;
    ProtocolReply(ProtocolReply&& other) noexcept;
    ProtocolReply& operator=(ProtocolReply&& other) noexcept;
};


class Protocol {
public:
   
    static constexpr std::size_t kMaxLineBytes = 64 * 1024;

    explicit Protocol(const std::string& public_dir = "public");
    ~Protocol();

    Protocol(const Protocol&) = delete;
    Protocol& operator=(const Protocol&) = delete;

    ProtocolReply handleLine(std::string line) const;

private:
   
    int openPublicFile(const std::string& relative_path, std::uint64_t& file_size) const;

    int public_dir_fd_ = -1;
};

#endif
