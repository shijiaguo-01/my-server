#include "epoll_server.h"

#include <charconv>
#include <iostream>
#include <string_view>
#include <system_error>

namespace {

void printUsage(std::ostream& out, const char* program) {
    out << "Usage: " << program << " [options]\n"
        << "  --port <1..65535>          TCP port (default: 8888)\n"
        << "  --threads <1..256>         Worker threads (default: 4)\n"
        << "  --idle-timeout <1..86400>  Idle cleanup seconds (default: 30)\n"
        << "  -h, --help                 Show this help\n"
        << "Options also accept --name=value. Run from the project root so the\n"
        << "server can open ./public.\n";
}

bool parseInteger(std::string_view text, int& value) {
    if (text.empty()) {
        return false;
    }
    int parsed = 0;
    const auto result =
        std::from_chars(text.data(), text.data() + text.size(), parsed);
    if (result.ec != std::errc{} ||
        result.ptr != text.data() + text.size()) {
        return false;
    }
    value = parsed;
    return true;
}

}  

int main(int argc, char** argv) {
    ServerConfig config;

    for (int i = 1; i < argc; ++i) {
        const std::string_view argument(argv[i]);
        if (argument == "--help" || argument == "-h") {
            printUsage(std::cout, argv[0]);
            return 0;
        }

        std::string_view name = argument;
        std::string_view value;
        bool has_inline_value = false;
        const std::size_t equals = argument.find('=');
        if (equals != std::string_view::npos) {
            name = argument.substr(0, equals);
            value = argument.substr(equals + 1);
            has_inline_value = true;
        }

        const bool is_known =
            name == "--port" || name == "--threads" ||
            name == "--idle-timeout";
        if (!is_known) {
            std::cerr << "Unknown argument: " << argument << "\n\n";
            printUsage(std::cerr, argv[0]);
            return 2;
        }

        if (!has_inline_value) {
            if (i + 1 >= argc) {
                std::cerr << "Missing value for " << name << ".\n\n";
                printUsage(std::cerr, argv[0]);
                return 2;
            }
            value = argv[++i];
        }

        int parsed = 0;
        if (!parseInteger(value, parsed)) {
            std::cerr << "Invalid integer for " << name << ": '" << value
                      << "'\n";
            return 2;
        }

        if (name == "--port") {
            config.port = parsed;
        } else if (name == "--threads") {
            config.threads = parsed;
        } else {
            config.idle_timeout_seconds = parsed;
        }
    }

    if (config.port < 1 || config.port > 65535) {
        std::cerr << "--port must be in 1..65535.\n";
        return 2;
    }
    if (config.threads < 1 || config.threads > 256) {
        std::cerr << "--threads must be in 1..256.\n";
        return 2;
    }
    if (config.idle_timeout_seconds < 1 ||
        config.idle_timeout_seconds > 86400) {
        std::cerr << "--idle-timeout must be in 1..86400 seconds.\n";
        return 2;
    }

    try {
        EpollServer server(config);
        return server.run();
    } catch (const std::exception& error) {
        std::cerr << "[fatal] " << error.what() << '\n';
        return 1;
    }
}
