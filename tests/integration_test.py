#!/usr/bin/env python3
"""my-server 的黑盒集成测试。

构建 Release 可执行文件后，可在任意目录运行：
    python3 tests/integration_test.py --port 8889 --threads 4 --idle-timeout 5

脚本以项目根目录为当前工作目录启动 ./build/my-server，因此服务端会打开
真实的 ./public 目录。脚本在其中创建的临时文件总会在 main() 的 finally
块中删除。
"""

import argparse
import os
import re
import signal
import socket
import struct
import subprocess
import sys
import threading
import time
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[1]
PUBLIC_DIR = PROJECT_ROOT / "public"

HELP_LINES = [
    b"Commands:",
    b"  PING                -> PONG",
    b"  ECHO <msg>          -> ECHO <msg>",
    b"  GET <file>          -> FILE <size>, then <size> raw bytes",
    b"  HELP                -> this help",
    b"  QUIT                -> BYE, then close",
]


class LineClient:
    def __init__(self, port, timeout=3.0, receive_buffer=None):
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        if receive_buffer is not None:
            self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, receive_buffer)
        self.sock.settimeout(timeout)
        self.sock.connect(("127.0.0.1", port))
        self.buffer = bytearray()

    def send(self, data):
        self.sock.sendall(data)

    def send_line(self, line):
        self.send(line + b"\n")

    def _fill(self):
        chunk = self.sock.recv(65536)
        if not chunk:
            raise EOFError("server closed the connection before the expected bytes")
        self.buffer.extend(chunk)

    def read_line(self, limit=1024 * 1024):
        while True:
            newline = self.buffer.find(b"\n")
            if newline >= 0:
                line = bytes(self.buffer[:newline])
                del self.buffer[: newline + 1]
                return line
            if len(self.buffer) > limit:
                raise AssertionError("reply line exceeds test safety limit")
            self._fill()

    def read_exact(self, size):
        while len(self.buffer) < size:
            self._fill()
        data = bytes(self.buffer[:size])
        del self.buffer[:size]
        return data

    def expect_eof(self, timeout):
        self.sock.settimeout(timeout)
        if self.buffer:
            raise AssertionError(f"unexpected bytes before EOF: {bytes(self.buffer[:80])!r}")
        data = self.sock.recv(1024)
        if data:
            raise AssertionError(f"unexpected bytes before EOF: {data[:80]!r}")

    def close(self):
        try:
            self.sock.close()
        except OSError:
            pass

    def abort_with_rst(self):
        # SO_LINGER {on=1, seconds=0}：close() 发送 RST 而不是 FIN，
        # 用于在文件仍打开时触发服务端的 send/sendfile 错误路径。
        self.sock.setsockopt(
            socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0)
        )
        self.close()


class ServerUnderTest:
    def __init__(self, binary, port, threads, idle_timeout):
        self.binary = binary
        self.port = port
        self.threads = threads
        self.idle_timeout = idle_timeout
        self.proc = None
        self.reader = None
        self._log_lines = []
        self._log_lock = threading.Lock()

    def _read_output(self):
        for line in self.proc.stdout:
            with self._log_lock:
                self._log_lines.append(line)

    def logs(self):
        with self._log_lock:
            return "".join(self._log_lines)

    def wait_for_log(self, needle, timeout=5.0):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if needle in self.logs():
                return
            if self.proc.poll() is not None:
                break
            time.sleep(0.02)
        raise RuntimeError(f"server log never contained {needle!r}; logs:\n{self.logs()}")

    def start(self):
        if not self.binary.is_file():
            raise RuntimeError(f"server binary not found: {self.binary}")
        command = [
            str(self.binary),
            "--port",
            str(self.port),
            "--threads",
            str(self.threads),
            "--idle-timeout",
            str(self.idle_timeout),
        ]
        self.proc = subprocess.Popen(
            command,
            cwd=str(PROJECT_ROOT),
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            encoding="utf-8",
            errors="replace",
            bufsize=1,
        )
        self.reader = threading.Thread(target=self._read_output, daemon=True)
        self.reader.start()

        # 监听日志行只有在 bind/listen/timerfd 设置完成后才会打印，
        # 因此它也证明是该进程（而不是残留的旧服务）占用了端口。
        self.wait_for_log(f"[server] listening on port {self.port} ")

        deadline = time.monotonic() + 5.0
        last_error = None
        while time.monotonic() < deadline:
            if self.proc.poll() is not None:
                break
            client = None
            try:
                client = LineClient(self.port, timeout=0.5)
                client.send_line(b"PING")
                if client.read_line() != b"PONG":
                    raise AssertionError("readiness PING received a non-PONG reply")
                client.send_line(b"QUIT")
                if client.read_line() != b"BYE":
                    raise AssertionError("readiness QUIT received a non-BYE reply")
                client.expect_eof(1.0)
                return
            except (OSError, EOFError, AssertionError) as error:
                last_error = error
                time.sleep(0.05)
            finally:
                if client is not None:
                    client.close()
        raise RuntimeError(
            f"server did not become ready ({last_error}); exit={self.proc.poll()}; "
            f"logs:\n{self.logs()}"
        )

    def stop(self):
        if self.proc is None:
            return None
        if self.proc.poll() is None:
            self.proc.send_signal(signal.SIGTERM)
            try:
                self.proc.wait(timeout=5.0)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=2.0)
        if self.reader is not None:
            self.reader.join(timeout=2.0)
        return self.proc.returncode

    def fd_count(self):
        return len(os.listdir(f"/proc/{self.proc.pid}/fd"))

    def thread_count(self):
        return len(os.listdir(f"/proc/{self.proc.pid}/task"))


def make_pattern(size):
    block = bytes(range(256)) * 256  
    return (block * (size // len(block) + 1))[:size]


def expected_header(size):
    return f"FILE {size}".encode("ascii")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--binary",
        default=str(PROJECT_ROOT / "build" / "my-server"),
        help="path to the compiled server binary",
    )
    parser.add_argument("--port", type=int, default=8889)
    parser.add_argument("--threads", type=int, default=4)
    parser.add_argument("--idle-timeout", type=int, default=5)
    parser.add_argument(
        "--allow-extra-threads",
        action="store_true",
        help="allow sanitizer runtime helper threads in the thread-count check",
    )
    args = parser.parse_args()

    checks = []

    def checkpoint(condition, message):
        if not condition:
            raise AssertionError(message)
        checks.append(message)
        print(f"  [PASS] {message}", flush=True)

    suffix = f"{os.getpid()}-{time.time_ns()}"
    prefix = f".integration-{suffix}"
    nested_dir = PUBLIC_DIR / f"{prefix}-subdir"
    nested_file = nested_dir / "note.txt"
    nested_data = b"nested regular file served from public/subdir\n"
    large_file = PUBLIC_DIR / f"{prefix}-large.bin"
    large_size = 16 * 1024 * 1024
    large_data = make_pattern(large_size)
    empty_file = PUBLIC_DIR / f"{prefix}-empty.txt"
    file_link = PUBLIC_DIR / f"{prefix}-link.txt"
    dir_link = PUBLIC_DIR / f"{prefix}-linkdir"
    hello_file = PUBLIC_DIR / "hello.txt"
    hello_data = hello_file.read_bytes()

    server = None
    exit_code = 1
    test_failure = None

    try:
        if not (1 <= args.port <= 65535):
            raise ValueError("--port must be in 1..65535")
        if not (1 <= args.idle_timeout <= 86400):
            raise ValueError("--idle-timeout must be in 1..86400")

        nested_dir.mkdir()
        nested_file.write_bytes(nested_data)
        large_file.write_bytes(large_data)
        empty_file.write_bytes(b"")
        os.symlink("hello.txt", file_link)
        os.symlink(str(nested_dir.resolve()), dir_link)

        print("=== my-server integration test ===", flush=True)
        print(
            f"binary={args.binary} port={args.port} threads={args.threads} "
            f"idle-timeout={args.idle_timeout}s",
            flush=True,
        )

        server = ServerUnderTest(
            Path(args.binary).resolve(), args.port, args.threads, args.idle_timeout
        )
        server.start()
        print(f"server pid={server.proc.pid}", flush=True)

        observed_threads = server.thread_count()
        if args.allow_extra_threads:
            # TSan 会额外启动一个运行时线程；正常运行时不允许多余线程。
            checkpoint(
                observed_threads >= args.threads + 1,
                f"线程模型（允许 sanitizer 辅助线程）：/proc 中有 {observed_threads} 个任务，至少 {args.threads + 1} 个",
            )
        else:
            checkpoint(
                observed_threads == args.threads + 1,
                f"线程模型：1 个 epoll 主线程 + {args.threads} 个固定 worker（/proc 中 {observed_threads} 个任务）",
            )

        #基础行协议、CRLF 与分段输入 
        client = LineClient(args.port)
        try:
            client.send_line(b"PING")
            checkpoint(client.read_line() == b"PONG", "PING -> PONG")

            client.send_line(b"ECHO hello world")
            checkpoint(client.read_line() == b"ECHO hello world", "ECHO hello world 原样回显")

            client.send(b"EC")
            time.sleep(0.03)
            client.send(b"HO  two  spaces \r\n")
            checkpoint(
                client.read_line() == b"ECHO  two  spaces ",
                "分段输入与 CRLF 被正确拼接/去尾 CR，ECHO 保留消息内部空格",
            )

            client.send_line(b"FOO bar")
            checkpoint(client.read_line() == b"ERR unknown", "未知命令 -> ERR unknown")

            client.send_line(b"")
            checkpoint(client.read_line() == b"ERR unknown", "空行 -> ERR unknown")

            client.send_line(b"PING extra")
            checkpoint(client.read_line() == b"ERR unknown", "PING 带多余参数按未知命令处理")

            client.send_line(b"QUIT")
            checkpoint(client.read_line() == b"BYE", "QUIT -> BYE")
            client.expect_eof(2.0)
            checkpoint(True, "QUIT 回复 BYE 后服务端关闭连接")
        finally:
            client.close()

        #  HELP 按文档返回六行回复 
        client = LineClient(args.port)
        try:
            client.send_line(b"HELP")
            help_reply = [client.read_line() for _ in HELP_LINES]
            checkpoint(help_reply == HELP_LINES, "HELP 返回完整的 6 行帮助文本")
            client.send_line(b"PING")
            checkpoint(client.read_line() == b"PONG", "HELP 后连接保持可复用")
            client.send_line(b"QUIT")
            client.read_line()
            client.expect_eof(2.0)
        finally:
            client.close()

        # EPOLLRDHUP：写半关闭后仍能收到完整回复
        client = LineClient(args.port)
        try:
            client.send_line(b"PING")
            client.sock.shutdown(socket.SHUT_WR)
            checkpoint(
                client.read_line() == b"PONG",
                "客户端 shutdown(SHUT_WR) 发送 FIN 后仍收到 PONG（EPOLLRDHUP 半关闭处理）",
            )
            client.expect_eof(2.0)
            checkpoint(True, "半关闭请求处理完成后服务端关闭连接")
        finally:
            client.close()

        #  普通文件下载与零字节文件 
        client = LineClient(args.port)
        try:
            client.send_line(b"GET hello.txt")
            checkpoint(
                client.read_line() == expected_header(len(hello_data)),
                f"GET hello.txt -> FILE {len(hello_data)}",
            )
            checkpoint(
                client.read_exact(len(hello_data)) == hello_data,
                "GET hello.txt 正文与 public/hello.txt 字节完全一致",
            )
            client.send_line(b"PING")
            checkpoint(client.read_line() == b"PONG", "GET 正文结束后同一连接可继续请求")
            client.send_line(b"QUIT")
            client.read_line()
            client.expect_eof(2.0)
        finally:
            client.close()

        client = LineClient(args.port)
        try:
            client.send_line(b"GET " + empty_file.name.encode())
            checkpoint(client.read_line() == b"FILE 0", "GET 空普通文件 -> FILE 0 且无正文")
            client.send_line(b"PING")
            checkpoint(client.read_line() == b"PONG", "空文件发送完成后 file_fd 已关闭且协议仍同步")
            client.send_line(b"QUIT")
            client.read_line()
            client.expect_eof(2.0)
        finally:
            client.close()

        #  流水线请求按顺序回复 
        client = LineClient(args.port)
        try:
            client.send(
                b"PING\nECHO one\nPING\nECHO two words\nQUIT\nECHO ignored\nPING\n"
            )
            replies = [client.read_line() for _ in range(5)]
            checkpoint(
                replies
                == [b"PONG", b"ECHO one", b"PONG", b"ECHO two words", b"BYE"],
                "同一 recv 中的多条请求按输入顺序返回",
            )
            client.expect_eof(2.0)
            checkpoint(True, "流水线中的 QUIT 发出 BYE 后关闭连接并丢弃后续请求")
        finally:
            client.close()

        #  GET 子目录与拒绝场景 
        nested_relative = f"{nested_dir.name}/note.txt".encode()
        client = LineClient(args.port)
        try:
            client.send_line(b"GET " + nested_relative)
            checkpoint(
                client.read_line() == expected_header(len(nested_data)),
                "GET 支持 public/ 下子目录中的普通文件",
            )
            checkpoint(
                client.read_exact(len(nested_data)) == nested_data,
                "子目录文件正文逐字节一致",
            )

            bad_paths = [
                b"../CMakeLists.txt",
                b"/etc/passwd",
                b"..\\CMakeLists.txt",
                b"./hello.txt",
                b"public/hello.txt",
                b"missing.txt",
                b"hello.txt/",
                nested_dir.name.encode() + b"/../hello.txt",
                nested_dir.name.encode(),  # 真实目录，不是普通文件
                file_link.name.encode(),  # 最后一级分量是符号链接
                (dir_link.name + "/note.txt").encode(),  # 中间分量是符号链接
                b"",  # 发送 "GET " 但不带文件名
            ]
            for bad_path in bad_paths:
                client.send_line(b"GET " + bad_path)
                reply = client.read_line()
                if reply != b"ERR 404":
                    raise AssertionError(
                        f"GET {bad_path!r} returned {reply!r}, expected b'ERR 404'"
                    )
            checkpoint(
                True,
                "GET 拒绝 ..、绝对路径、反斜杠、. 组件、符号链接（末级和中间级）、目录及缺失/空文件名，统一 ERR 404",
            )
            client.send_line(b"GET")
            checkpoint(client.read_line() == b"ERR 404", "无参数的 GET 返回 ERR 404")
            client.send_line(b"PING")
            checkpoint(client.read_line() == b"PONG", "连续 404 后连接仍保持同步并可继续使用")
            client.send_line(b"QUIT")
            client.read_line()
            client.expect_eof(2.0)
        finally:
            client.close()

        #  防御性行长度上限（基础规范之外的扩展） 
        client = LineClient(args.port)
        try:
            client.send_line(b"A" * (64 * 1024 + 1))
            checkpoint(
                client.read_line() == b"ERR line too long",
                "超过 64 KiB 的单行返回 ERR line too long",
            )
            client.expect_eof(2.0)
            checkpoint(True, "超长行错误回复后关闭连接，避免无界缓冲")
        finally:
            client.close()

        #  背压下的 sendfile 大文件正文（EAGAIN 后续发） 
        client = LineClient(args.port, timeout=15.0, receive_buffer=4096)
        try:
            client.send_line(b"GET " + large_file.name.encode())
            # 故意暂不读取，让服务端先填满 socket 发送缓冲区，
            # 从而使 sendfile() 返回 EAGAIN 并保持部分发送状态。
            time.sleep(0.4)
            checkpoint(
                client.read_line() == expected_header(large_size),
                f"16 MiB 文件先收到 FILE {large_size} 头部",
            )
            body = client.read_exact(large_size)
            checkpoint(body == large_data, "16 MiB 正文逐字节一致（sendfile 在 EAGAIN 后从 file_offset 续发）")
            client.send_line(b"PING")
            checkpoint(client.read_line() == b"PONG", "大文件续发完成后连接可复用且 file_fd 已关闭")
            client.send_line(b"QUIT")
            client.read_line()
            client.expect_eof(2.0)
        finally:
            client.close()

        #  大文件传输途中的突然断开 
        client = LineClient(args.port, timeout=5.0, receive_buffer=4096)
        try:
            client.send_line(b"GET " + large_file.name.encode())
            client.read_line()  # 读取头部；此时正文已开始发送，且大部分尚未发出
            client.abort_with_rst()
        finally:
            client.close()
        time.sleep(0.4)

        probe = LineClient(args.port)
        try:
            probe.send_line(b"PING")
            checkpoint(
                probe.read_line() == b"PONG",
                "客户端在下载中 RST 断开后服务器仍存活（SIGPIPE 已忽略，错误发送路径关闭连接）",
            )
            probe.send_line(b"QUIT")
            probe.read_line()
            probe.expect_eof(2.0)
        finally:
            probe.close()

        #  反复中断下载不得泄漏文件描述符 
        time.sleep(0.4)
        baseline_fds = server.fd_count()
        for _ in range(12):
            aborted = LineClient(args.port, timeout=5.0, receive_buffer=4096)
            try:
                aborted.send_line(b"GET " + large_file.name.encode())
                aborted.read_line()
                aborted.abort_with_rst()
            finally:
                aborted.close()

        fd_deadline = time.monotonic() + 4.0
        final_fds = server.fd_count()
        while time.monotonic() < fd_deadline and final_fds != baseline_fds:
            time.sleep(0.05)
            final_fds = server.fd_count()
        checkpoint(
            final_fds == baseline_fds,
            f"12 次下载中断后无 fd 泄漏（/proc/{server.proc.pid}/fd: {baseline_fds} -> {final_fds}）",
        )

        #  timerfd 空闲清理 
        time.sleep(0.35)
        idle_logs_before = len(
            re.findall(r"\[idle\] close fd \d+", server.logs())
        )
        idle_client = LineClient(args.port, timeout=args.idle_timeout + 3.0)
        try:
            idle_client.send_line(b"PING")
            checkpoint(idle_client.read_line() == b"PONG", "空闲测试连接先正常完成 PING")
            idle_started = time.monotonic()
            idle_client.expect_eof(args.idle_timeout + 3.0)
            idle_elapsed = time.monotonic() - idle_started
        finally:
            idle_client.close()

        checkpoint(
            args.idle_timeout - 0.4 <= idle_elapsed <= args.idle_timeout + 1.5,
            f"静默连接在 {idle_elapsed:.2f}s 后被关闭（超时 {args.idle_timeout}s，timerfd 扫描周期 0.25s）",
        )

        log_deadline = time.monotonic() + 1.5
        idle_matches = re.findall(r"\[idle\] close fd \d+", server.logs())
        while time.monotonic() < log_deadline and len(idle_matches) <= idle_logs_before:
            time.sleep(0.02)
            idle_matches = re.findall(r"\[idle\] close fd \d+", server.logs())
        checkpoint(
            len(idle_matches) > idle_logs_before,
            f"日志包含新增空闲清理记录：{idle_matches[-1] if idle_matches else '<none>'}",
        )

        post_idle = LineClient(args.port)
        try:
            post_idle.send_line(b"PING")
            checkpoint(
                post_idle.read_line() == b"PONG",
                "空闲连接被清理后服务器仍可接受新连接并正常响应",
            )
            post_idle.send_line(b"QUIT")
            post_idle.read_line()
            post_idle.expect_eof(2.0)
        finally:
            post_idle.close()

        return_code = server.stop()
        checkpoint(return_code == 0, f"SIGTERM 触发优雅退出（exit code {return_code}）")

        exit_code = 0
    except Exception as error:  # noqa: BLE001 - 报告所有失败，然后清理
        test_failure = f"{type(error).__name__}: {error}"
        print(f"\n[FAIL] {test_failure}", flush=True)
        import traceback

        traceback.print_exc()
    finally:
        if server is not None:
            if server.proc is not None and server.proc.poll() is None:
                server.stop()
            print("\n--- server stdout/stderr (captured) ---", flush=True)
            print(server.logs().rstrip() or "<empty>", flush=True)
            print("--- end of server output ---", flush=True)

        for link in (file_link, dir_link):
            try:
                link.unlink()
            except FileNotFoundError:
                pass
        for path in (nested_file, large_file, empty_file):
            try:
                path.unlink()
            except FileNotFoundError:
                pass
        try:
            nested_dir.rmdir()
        except FileNotFoundError:
            pass

    print("\n=== summary ===", flush=True)
    if test_failure is None:
        print(f"ALL {len(checks)} CHECKS PASSED", flush=True)
    else:
        print(f"FAILED after {len(checks)} passing checks: {test_failure}", flush=True)
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
