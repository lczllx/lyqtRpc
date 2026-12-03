// test_shm_soak.cc — SHM 长期运行 / 生命周期压力测试
//
// 测什么（短时单测触发不了的生命周期问题）：
//   1. 持续收发 + 高频 ring 回绕：小环上两个线程压缩写 Flat 请求，逐条校验
//      回显字节，并断言 fd / 线程数 / 段数在流量前后不变。
//   2. 高频 client connect/disconnect：同一个长期运行的 helper 服务端上反复
//      接入/断开，累计会话数远超 max_clients。验证：
//        - max_clients 是并发上限：占满后新连接被立即关闭；
//        - 客户端退出后服务端回收会话资源（段 unlink、eventfd 关闭），
//          helper 的 fd / 线程 / 段数回到基线，槽位编号可复用；
//        - 一个 client 的生命周期不影响其他会话（steady client 全程可用）。
//      会话死亡由客户端关闭握手 socket 触发（存活通道，见 shm_channel.hpp
//      set_peer_fd），服务端不能在 eventfd 上感知对端关闭。
//   3. 高频 server 重启 / 异常退出：每轮起 helper → 往返 → SIGKILL → 收尸 →
//      客户端判死 → 再起；断言旧段在下一轮被 reclaim_stale_segment 回收
//      （段数恒为 1，不累积）。
//
// 时长由 LCZ_SHM_SOAK_SECONDS 控制（缺省 3 秒，进 CI）；小时级用
// rpc/tests/run_shm_soak.sh。断言口径：
//   - fd / 线程 / 段数严格相等（增长才是 bug）；
//   - RSS 只在非 sanitizer 构建做宽容上限（ASan quarantine / TSan shadow 会
//     污染 RSS）；
//   - 回绕次数用「累计 payload 字节 >= K × 请求环容量」间接证明，sanitizer
//     构建降低 K。
// 不测什么：并发写入契约见 test_shm_concurrency.cc；坏帧/环满/单次崩溃见
//          test_shm_fault.cc 与 test_shm_zero_copy_path.cc。

#include <gtest/gtest.h>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <dirent.h>
#include <fcntl.h>
#include <map>
#include <mutex>
#include <span>
#include <string>
#include <string_view>
#include <sys/socket.h>
#include <sys/syscall.h>
#include <sys/un.h>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>
#include <vector>

#include "flatbuffers/flatbuffers.h"
#include "rpc_message_generated.h"
#include "src/client/shm_client_zc.hpp"
#include "src/general/shm_zc_adaptor.hpp"
#include "src/server/shm_server_zc.hpp"

using lcz_rpc::FlatResponseWriter;
using lcz_rpc::RpcError;
using lcz_rpc::ShmClientZc;
using lcz_rpc::ShmServerZc;
using lcz_rpc::ShmZcReader;
namespace fb = lcz_rpc::fb;

namespace
{
#if defined(__SANITIZE_ADDRESS__) || defined(__SANITIZE_THREAD__)
    constexpr bool kSanitized = true;
#else
    constexpr bool kSanitized = false;
#endif

    int soak_seconds()
    {
        int seconds = 3;
        if (const char *env = std::getenv("LCZ_SHM_SOAK_SECONDS"))
        {
            const int parsed = std::atoi(env);
            if (parsed > 0)
                seconds = parsed;
        }
        if (seconds < 1)
            seconds = 1;
        if (seconds > 86400)
            seconds = 86400;
        return seconds;
    }

    std::string pid_suffix()
    {
        return std::to_string(static_cast<long>(::getpid()));
    }

    // 19 字符：t<tid>-<16 hex seq>，与用例 1 的活性上界断言一致
    std::string make_id(uint32_t tid, uint64_t seq)
    {
        char buf[32];
        std::snprintf(buf, sizeof(buf), "t%u-%016llx", tid,
                      static_cast<unsigned long long>(seq));
        return buf;
    }

    std::vector<uint8_t> make_payload(uint32_t tid, uint64_t seq, size_t len)
    {
        std::vector<uint8_t> v(len);
        for (size_t i = 0; i < len; ++i)
            v[i] = static_cast<uint8_t>((tid * 131u + seq * 17u + i * 7u) & 0xFFu);
        return v;
    }

    int count_dir_entries(const char *dir)
    {
        DIR *d = opendir(dir);
        if (!d)
            return -1;
        int n = 0;
        while (readdir(d) != nullptr)
            ++n;
        closedir(d);
        return n;
    }

    struct Sample
    {
        int fds = -1;
        int threads = -1;
        long rss_kb = -1;
    };

    Sample sample_pid(pid_t pid)
    {
        Sample s;
        const std::string base = "/proc/" + std::to_string(static_cast<long>(pid));
        const int entries = count_dir_entries((base + "/fd").c_str());
        if (entries >= 2)
            s.fds = entries - 2; // . 与 ..

        FILE *f = std::fopen((base + "/status").c_str(), "r");
        if (!f)
            return s;
        char line[256];
        while (std::fgets(line, sizeof(line), f))
        {
            if (std::sscanf(line, "Threads: %d", &s.threads) == 1)
                continue;
            if (std::sscanf(line, "VmRSS: %ld kB", &s.rss_kb) == 1)
                continue;
        }
        std::fclose(f);
        return s;
    }

    Sample sample_now() { return sample_pid(::getpid()); }

    // 已 join 的线程偶尔还会在 /proc 里多算一个（ASan 下实测约 0.2%），这是
    // 内核任务回收的瞬时抖动，不是泄漏。稳态基线取窗口内的最小值，终值比较
    // 前用 sample_settled 有界重试；真正的泄漏会一直高于基线，重试不会消失。
    Sample sample_stable(int iterations = 10, int gap_ms = 20)
    {
        Sample best = sample_now();
        for (int i = 0; i < iterations; ++i)
        {
            std::this_thread::sleep_for(std::chrono::milliseconds(gap_ms));
            const Sample t = sample_now();
            if (t.fds >= 0 && (best.fds < 0 || t.fds < best.fds))
                best.fds = t.fds;
            if (t.threads >= 0 && (best.threads < 0 || t.threads < best.threads))
                best.threads = t.threads;
            best.rss_kb = t.rss_kb;
        }
        return best;
    }

    Sample sample_settled(const Sample &baseline, int timeout_ms = 250)
    {
        const auto deadline = std::chrono::steady_clock::now() +
                              std::chrono::milliseconds(timeout_ms);
        Sample s = sample_now();
        while ((s.fds != baseline.fds || s.threads != baseline.threads) &&
               std::chrono::steady_clock::now() < deadline)
        {
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
            s = sample_now();
        }
        return s;
    }

    // 其他进程（helper 服务端）的同一套稳定基线 / 有界回落取法
    Sample sample_pid_stable(pid_t pid, int iterations = 10, int gap_ms = 20)
    {
        Sample best = sample_pid(pid);
        for (int i = 0; i < iterations; ++i)
        {
            std::this_thread::sleep_for(std::chrono::milliseconds(gap_ms));
            const Sample t = sample_pid(pid);
            if (t.fds >= 0 && (best.fds < 0 || t.fds < best.fds))
                best.fds = t.fds;
            if (t.threads >= 0 && (best.threads < 0 || t.threads < best.threads))
                best.threads = t.threads;
        }
        return best;
    }

    Sample sample_pid_settled(pid_t pid, const Sample &baseline, int timeout_ms = 500)
    {
        const auto deadline = std::chrono::steady_clock::now() +
                              std::chrono::milliseconds(timeout_ms);
        Sample s = sample_pid(pid);
        while ((s.fds != baseline.fds || s.threads != baseline.threads) &&
               std::chrono::steady_clock::now() < deadline)
        {
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
            s = sample_pid(pid);
        }
        return s;
    }


    // prefix 不带前导斜杠，与 ShmServerZc 的 shm 命名一致
    bool has_shm_prefix(const char *name, const std::string &head)
    {
        return std::strncmp(name, head.c_str(), head.size()) == 0;
    }

    int count_shm_segments(const std::string &prefix)
    {
        DIR *d = opendir("/dev/shm");
        if (!d)
            return -1;
        const std::string head = prefix + "_";
        int n = 0;
        while (dirent *e = readdir(d))
        {
            if (std::strcmp(e->d_name, ".") == 0 || std::strcmp(e->d_name, "..") == 0)
                continue;
            if (has_shm_prefix(e->d_name, head))
                ++n;
        }
        closedir(d);
        return n;
    }

    void unlink_shm_prefix(const std::string &prefix)
    {
        DIR *d = opendir("/dev/shm");
        if (!d)
            return;
        const std::string head = prefix + "_";
        std::vector<std::string> names;
        while (dirent *e = readdir(d))
        {
            if (has_shm_prefix(e->d_name, head))
                names.emplace_back(e->d_name);
        }
        closedir(d);
        for (const auto &name : names)
            shm_unlink(("/" + name).c_str());
    }

    // 等服务端回收（段 unlink 由 worker 线程异步完成），返回最后观察到的数量。
    // 超时说明回收没发生，调用方按失败处理。
    int wait_segment_count(const std::string &prefix, int expected, int timeout_ms = 3000)
    {
        const auto deadline = std::chrono::steady_clock::now() +
                              std::chrono::milliseconds(timeout_ms);
        int n = count_shm_segments(prefix);
        while (n != expected && std::chrono::steady_clock::now() < deadline)
        {
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
            n = count_shm_segments(prefix);
        }
        return n;
    }

    // 共享一个 ShmClientZc 的 echo 客户端：handler 按 rid 唤醒等待方；
    // 析构先 shutdown（join 响应线程）再销毁成员，避免回调碰到已析构的锁。
    class FlatEchoClient
    {
    public:
        explicit FlatEchoClient(const std::string &notify) : _client(notify)
        {
            _client.setFlatResponseHandler([this](const fb::RpcResponse &resp)
                                           {
                const std::string id = ShmZcReader::strval(resp.id());
                std::vector<uint8_t> result;
                if (resp.result())
                    result.assign(resp.result()->begin(), resp.result()->end());
                std::lock_guard<std::mutex> lk(_mtx);
                auto it = _waiters.find(id);
                if (it == _waiters.end())
                {
                    ++_unexpected;
                    return;
                }
                it->second.result = std::move(result);
                it->second.done = true;
                ++_received;
                _cv.notify_all(); });
        }

        ~FlatEchoClient() { _client.shutdown(); }

        bool connect(int timeout_ms = 5000)
        {
            const auto deadline = std::chrono::steady_clock::now() +
                                  std::chrono::milliseconds(timeout_ms);
            while (true)
            {
                _client.connect();
                if (_client.connected())
                    return true;
                if (std::chrono::steady_clock::now() >= deadline)
                    return false;
                std::this_thread::sleep_for(std::chrono::milliseconds(10));
            }
        }

        bool connected() { return _client.connected(); }
        ShmClientZc &raw() { return _client; }

        bool echo(std::string_view id, std::span<const uint8_t> payload,
                  std::vector<uint8_t> &out, int timeout_ms = 10000)
        {
            const std::string key(id);
            {
                std::lock_guard<std::mutex> lk(_mtx);
                _waiters[key] = Waiter{};
            }
            if (!_client.send_flat(id, "echo", std::string_view{}, std::string_view{}, payload))
            {
                std::lock_guard<std::mutex> lk(_mtx);
                _waiters.erase(key);
                return false;
            }
            ++_sent;

            std::unique_lock<std::mutex> lk(_mtx);
            // 条件变量统一 system_clock：libstdc++ 的 steady_clock wait_until
            // 走 pthread_cond_clockwait，旧版 TSan 会误报（见同目录其他用例）。
            if (!_cv.wait_until(lk,
                                std::chrono::system_clock::now() +
                                    std::chrono::milliseconds(timeout_ms),
                                [&]
                                {
                                    auto it = _waiters.find(key);
                                    return it != _waiters.end() && it->second.done;
                                }))
            {
                _waiters.erase(key);
                ++_timed_out;
                return false;
            }
            auto it = _waiters.find(key);
            out = std::move(it->second.result);
            _waiters.erase(it);
            return true;
        }

        void shutdown() { _client.shutdown(); }

        long sent() const { return _sent.load(); }
        long received() const { return _received.load(); }
        long unexpected() const { return _unexpected.load(); }

    private:
        struct Waiter
        {
            bool done = false;
            std::vector<uint8_t> result;
        };

        ShmClientZc _client;
        std::mutex _mtx;
        std::condition_variable _cv;
        std::map<std::string, Waiter> _waiters;
        std::atomic<long> _sent{0};
        std::atomic<long> _received{0};
        std::atomic<long> _unexpected{0};
        std::atomic<long> _timed_out{0};
    };

    bool flat_echo(const fb::RpcRequest &req, FlatResponseWriter &resp)
    {
        if (req.params() && req.params()->size() > 0)
        {
            resp.set_result(std::span<const uint8_t>(req.params()->data(),
                                                     req.params()->size()));
        }
        return resp.send();
    }
}

// 1. 持续收发 + 高频回绕（in-process server/client）
TEST(ShmSoakTest, FlatRingWrapsUnderSustainedTraffic)
{
    const std::string path = "/tmp/lcz_soak_wrap_notify_" + pid_suffix();
    const std::string prefix = "lcz_soak_wrap_" + pid_suffix();
    unlink(path.c_str());
    unlink_shm_prefix(prefix);

    constexpr size_t kReqRing = 32 * 1024;
    constexpr size_t kRespRing = 64 * 1024;
    constexpr size_t kSmallLen = 64;
    constexpr size_t kLargeLen = 8192;

    // 活性上界：单帧必须放得进环的一半（见 shm_channel 的空环楔死修复）。
    // 每线程最多 1 条在途 ⇒ 总在途 ≤ 2 帧，也保证响应环不会瞬间写满
    // （服务端响应写 wait=0，环满时静默丢弃）。
    ASSERT_LT(lcz_rpc::flat_request_bound(19, 4, 0, 0, kLargeLen) + 24, kReqRing / 2);
    ASSERT_LT(lcz_rpc::flat_response_bound(19, kLargeLen) + 24, kRespRing / 2);

    ShmServerZc server(path, prefix, kReqRing, kRespRing, /*max_clients*/4,
                       /*workers*/1);
    server.setFlatHandler([](const fb::RpcRequest &req, FlatResponseWriter &resp)
                          { flat_echo(req, resp); });

    std::thread server_thread([&server]
                              { server.start(); });

    FlatEchoClient client(path);
    ASSERT_TRUE(client.connect()) << "client connect failed";

    // warmup：确认往返正确后再取资源基线
    std::vector<uint8_t> warm_out;
    const std::vector<uint8_t> warm = make_payload(0, 0, kSmallLen);
    ASSERT_TRUE(client.echo(make_id(0, 0), warm, warm_out));
    ASSERT_EQ(warm_out, warm);

    const Sample baseline = sample_stable();
    ASSERT_EQ(count_shm_segments(prefix), 1);

    const auto deadline = std::chrono::steady_clock::now() +
                          std::chrono::seconds(soak_seconds());
    constexpr uint32_t kSenders = 2;
    std::atomic<long> failures{0};
    std::atomic<unsigned long long> payload_bytes{0};

    std::vector<std::thread> senders;
    senders.reserve(kSenders);
    for (uint32_t t = 0; t < kSenders; ++t)
    {
        senders.emplace_back([&, t]
                             {
            uint64_t seq = 0;
            while (std::chrono::steady_clock::now() < deadline)
            {
                const size_t len = (seq % 2 == 0) ? kSmallLen : kLargeLen;
                const std::string id = make_id(t, seq);
                const std::vector<uint8_t> payload = make_payload(t, seq, len);
                std::vector<uint8_t> out;
                if (client.echo(id, payload, out) && out == payload)
                    payload_bytes.fetch_add(len, std::memory_order_relaxed);
                else
                    failures.fetch_add(1, std::memory_order_relaxed);
                ++seq;
            } });
    }
    for (auto &sender : senders)
        sender.join();

    const Sample final_sample = sample_stable();
    const int segments = count_shm_segments(prefix);
    const long sent = client.sent();
    const long received = client.received();
    const long unexpected = client.unexpected();

    client.shutdown();
    server.stop();
    server_thread.join();
    unlink(path.c_str());
    unlink_shm_prefix(prefix);

    EXPECT_EQ(failures.load(), 0) << "payload mismatch or failed echo";
    EXPECT_EQ(received, sent) << "every sent request must get exactly one response";
    EXPECT_EQ(unexpected, 0) << "duplicate or late responses";
    EXPECT_EQ(final_sample.fds, baseline.fds) << "fd leak during sustained traffic";
    EXPECT_EQ(final_sample.threads, baseline.threads) << "thread leak during sustained traffic";
    EXPECT_EQ(segments, 1) << "shm segment leaked during sustained traffic";

    // 回绕次数：累计 payload 字节 >= K × 请求环容量。sanitizer 构建降档，
    // 避免慢速下把吞吐问题误判成回绕不足。
    constexpr unsigned long long kWrapK = kSanitized ? 5 : 20;
    EXPECT_GE(payload_bytes.load(), kWrapK * kReqRing)
        << "not enough traffic to prove repeated ring wrap-around";

    if (!kSanitized)
        EXPECT_LE(final_sample.rss_kb - baseline.rss_kb, 64 * 1024)
            << "RSS grew more than 64MB during sustained traffic";
}

#ifdef LCZ_SHM_SOAK_HELPER
namespace
{
    // 常驻 helper 服务端进程：spawn / 等 listen / SIGKILL 收尸
    class HelperProcess
    {
    public:
        HelperProcess() = default;
        ~HelperProcess()
        {
            if (_pid > 0)
            {
                kill(_pid, SIGKILL);
                int status = 0;
                waitpid(_pid, &status, 0);
            }
            if (!_notify.empty())
                unlink(_notify.c_str());
        }

        bool spawn(const std::string &notify, const std::string &prefix,
                   size_t req_size, size_t resp_size, int max_clients)
        {
            _notify = notify;
            const std::string req = std::to_string(req_size);
            const std::string resp = std::to_string(resp_size);
            const std::string max = std::to_string(max_clients);

            const pid_t pid = fork();
            if (pid < 0)
                return false;
            if (pid == 0)
            {
                const int devnull = open("/dev/null", O_WRONLY);
                if (devnull >= 0)
                {
                    dup2(devnull, STDOUT_FILENO);
                    dup2(devnull, STDERR_FILENO);
                    if (devnull > STDERR_FILENO)
                        close(devnull);
                }
                // 不把父进程的 fd 带进 helper，避免干扰段/资源的观测
#ifdef SYS_close_range
                if (syscall(SYS_close_range, 3u, ~0u, 0u) != 0)
#endif
                {
                    long max_fd = sysconf(_SC_OPEN_MAX);
                    if (max_fd < 0 || max_fd > 4096)
                        max_fd = 4096;
                    for (int fd = 3; fd < max_fd; ++fd)
                        close(fd);
                }
                execl(LCZ_SHM_SOAK_HELPER, LCZ_SHM_SOAK_HELPER, notify.c_str(),
                      prefix.c_str(), req.c_str(), resp.c_str(), max.c_str(),
                      static_cast<char *>(nullptr));
                _exit(127);
            }
            _pid = pid;
            return true;
        }

        // bind 后 notify path 才出现；listen 前有极小窗口，调用方 connect 重试
        bool wait_listening(int timeout_ms = 5000)
        {
            const auto deadline = std::chrono::steady_clock::now() +
                                  std::chrono::milliseconds(timeout_ms);
            while (std::chrono::steady_clock::now() < deadline)
            {
                if (access(_notify.c_str(), F_OK) == 0)
                    return true;
                int status = 0;
                if (waitpid(_pid, &status, WNOHANG) == _pid)
                {
                    _pid = -1;
                    _exited = true;
                    _status = status;
                    return false;
                }
                std::this_thread::sleep_for(std::chrono::milliseconds(5));
            }
            return false;
        }

        bool kill_and_reap(int sig = SIGKILL)
        {
            if (_pid > 0)
            {
                kill(_pid, sig);
                int status = 0;
                waitpid(_pid, &status, 0);
                _pid = -1;
                _exited = true;
                _status = status;
            }
            return WIFSIGNALED(_status) && WTERMSIG(_status) == sig;
        }

        // 运行中的 helper pid（用于 /proc 资源采样）；尚未 spawn / 已收尸时为 -1
        pid_t pid() const { return _pid; }

        std::string diag() const
        {
            if (!_exited)
                return "helper still running";
            if (WIFSIGNALED(_status))
                return "helper killed by signal " + std::to_string(WTERMSIG(_status));
            return "helper exited with " + std::to_string(WEXITSTATUS(_status));
        }

    private:
        std::string _notify;
        pid_t _pid = -1;
        int _status = 0;
        bool _exited = false;
    };

    // 服务端在并发上限时 accept 后立即 close；原始 socket 直接观察 EOF
    // （不依赖 ShmClient 的握手失败路径）。期望 recv 返回 0。
    int raw_reject_probe(const std::string &notify)
    {
        const int fd = socket(AF_UNIX, SOCK_STREAM, 0);
        if (fd < 0)
            return -1;
        struct sockaddr_un addr = {};
        addr.sun_family = AF_UNIX;
        std::strncpy(addr.sun_path, notify.c_str(), sizeof(addr.sun_path) - 1);
        if (::connect(fd, reinterpret_cast<struct sockaddr *>(&addr), sizeof(addr)) < 0)
        {
            close(fd);
            return -1;
        }
        struct timeval tv = {2, 0};
        setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
        char byte = 0;
        const ssize_t n = ::recv(fd, &byte, 1, 0);
        close(fd);
        if (n == 0)
            return 0;
        return n < 0 ? -2 : 1;
    }
}
#endif // LCZ_SHM_SOAK_HELPER

// 2. 高频 client connect/disconnect：同一个服务端，累计会话数远超 max_clients
TEST(ShmSoakTest, ClientChurnReclaimsSessions)
{
#ifdef LCZ_SHM_SOAK_HELPER
    const std::string prefix = "lcz_soak_churn_" + pid_suffix();
    unlink_shm_prefix(prefix);

    constexpr int kMaxClients = 4;
    constexpr size_t kRing = 8 * 1024;

    const std::string notify = "/tmp/lcz_soak_churn_notify_" + pid_suffix();
    unlink(notify.c_str());
    HelperProcess helper;
    ASSERT_TRUE(helper.spawn(notify, prefix, kRing, kRing, kMaxClients));
    ASSERT_TRUE(helper.wait_listening(5000)) << helper.diag();
    const pid_t helper_pid = helper.pid();
    ASSERT_GT(helper_pid, 0);

    // steady 会话贯穿整个用例：证明回收别的会话不影响仍在用的会话
    FlatEchoClient steady(notify);
    ASSERT_TRUE(steady.connect()) << "steady client connect failed";
    const std::vector<uint8_t> payload = make_payload(9, 1, 64);
    std::vector<uint8_t> out;
    ASSERT_TRUE(steady.echo("steady-initial", payload, out));
    ASSERT_EQ(out, payload);

    // (a) max_clients 是并发上限：占满所有槽位后，下一个连接被立即关闭
    std::vector<std::unique_ptr<FlatEchoClient>> fillers;
    for (int i = 1; i < kMaxClients; ++i)
    {
        auto c = std::make_unique<FlatEchoClient>(notify);
        ASSERT_TRUE(c->connect()) << "filler session " << i;
        ASSERT_TRUE(c->echo(make_id(10, static_cast<uint64_t>(i)), payload, out));
        ASSERT_EQ(out, payload);
        fillers.push_back(std::move(c));
    }
    ASSERT_EQ(wait_segment_count(prefix, kMaxClients), kMaxClients);
    EXPECT_EQ(raw_reject_probe(notify), 0)
        << "connection beyond concurrent max_clients should be closed immediately";

    // (b) 释放一个槽位：段被 unlink、编号复用，新连接立刻能接入
    fillers.pop_back(); // 析构即 shutdown
    EXPECT_EQ(wait_segment_count(prefix, kMaxClients - 1), kMaxClients - 1)
        << "server did not reclaim the disconnected session's segment";
    {
        auto c = std::make_unique<FlatEchoClient>(notify);
        ASSERT_TRUE(c->connect()) << "slot was not released after disconnect";
        ASSERT_TRUE(c->echo("reuse-slot", payload, out));
        ASSERT_EQ(out, payload);
        fillers.push_back(std::move(c));
    }
    ASSERT_EQ(wait_segment_count(prefix, kMaxClients), kMaxClients);
    EXPECT_EQ(raw_reject_probe(notify), 0);

    // 收掉填充会话，只留 steady，取服务端与测试进程的资源基线
    fillers.clear();
    ASSERT_EQ(wait_segment_count(prefix, 1), 1) << "filler sessions not reclaimed";
    const Sample helper_base = sample_pid_stable(helper_pid);
    const Sample client_base = sample_stable();

    // (c) 高频翻台：同一个服务端上累计会话数远超 max_clients
    const auto deadline = std::chrono::steady_clock::now() +
                          std::chrono::seconds(soak_seconds());
    long sessions = 0;
    long next_resource_check = 8;
    do
    {
        {
            FlatEchoClient churn(notify);
            ASSERT_TRUE(churn.connect()) << "churn session " << sessions;
            const std::vector<uint8_t> p =
                make_payload(20, static_cast<uint64_t>(sessions), 64);
            std::vector<uint8_t> churn_out;
            ASSERT_TRUE(churn.echo(make_id(20, static_cast<uint64_t>(sessions)), p, churn_out));
            ASSERT_EQ(churn_out, p);
            churn.shutdown();
        }
        ++sessions;

        // 每次断连后段数必须回到只有 steady 的 1 个
        EXPECT_EQ(wait_segment_count(prefix, 1), 1)
            << "session " << sessions << ": segment not reclaimed";
        EXPECT_LE(count_shm_segments(prefix), kMaxClients)
            << "session " << sessions << ": segments exceed concurrent cap";

        // steady 会话必须不受影响
        ASSERT_TRUE(steady.echo(make_id(21, static_cast<uint64_t>(sessions)), payload, out));
        ASSERT_EQ(out, payload);

        if (sessions >= next_resource_check)
        {
            const Sample h = sample_pid_settled(helper_pid, helper_base);
            EXPECT_EQ(h.fds, helper_base.fds)
                << "session " << sessions << ": helper fd leak";
            EXPECT_EQ(h.threads, helper_base.threads)
                << "session " << sessions << ": helper thread leak";
            const Sample c = sample_settled(client_base);
            EXPECT_EQ(c.fds, client_base.fds)
                << "session " << sessions << ": client-side fd leak";
            EXPECT_EQ(c.threads, client_base.threads)
                << "session " << sessions << ": client-side thread leak";
            next_resource_check += 16;
        }
    } while (std::chrono::steady_clock::now() < deadline || sessions < 8 * kMaxClients);

    EXPECT_GE(sessions, 8 * kMaxClients)
        << "total sessions must far exceed max_clients";

    steady.shutdown();
    ASSERT_TRUE(helper.kill_and_reap());
    unlink(notify.c_str());
    unlink_shm_prefix(prefix);
    EXPECT_EQ(count_shm_segments(prefix), 0);
#else
    GTEST_SKIP() << "soak helper not configured at build time";
#endif
}

// 3. 高频 server 重启 / 异常退出
TEST(ShmSoakTest, ServerRestartReclaimsSegments)
{
#ifdef LCZ_SHM_SOAK_HELPER
    const std::string prefix = "lcz_soak_restart_" + pid_suffix();
    unlink_shm_prefix(prefix);

    const int death_ms = kSanitized ? 5000 : 3000;
    const auto deadline = std::chrono::steady_clock::now() +
                          std::chrono::seconds(soak_seconds());

    Sample base;
    bool have_base = false;
    int rounds = 0;
    int seq = 0;
    do
    {
        const std::string notify = "/tmp/lcz_soak_restart_notify_" + pid_suffix() +
                                   "_" + std::to_string(++seq);
        unlink(notify.c_str());
        HelperProcess helper;
        ASSERT_TRUE(helper.spawn(notify, prefix, 32 * 1024, 32 * 1024, 8));
        ASSERT_TRUE(helper.wait_listening(5000)) << helper.diag();

        {
            FlatEchoClient client(notify);
            ASSERT_TRUE(client.connect()) << "round " << seq << ": connect failed";
            for (int k = 0; k < 3; ++k)
            {
                const std::vector<uint8_t> payload =
                    make_payload(static_cast<uint32_t>(seq), static_cast<uint64_t>(k), 64 + k);
                std::vector<uint8_t> out;
                ASSERT_TRUE(client.echo(make_id(70, seq * 3 + k), payload, out))
                    << "round " << seq << " echo " << k;
                ASSERT_EQ(out, payload);
            }
            ASSERT_EQ(count_shm_segments(prefix), 1);

            // 异常退出：SIGKILL 后必须先收尸再等判死——僵尸进程 kill(pid,0)
            // 仍返回 0，peerAlive() 会误判存活。
            ASSERT_TRUE(helper.kill_and_reap());
            const auto death_deadline = std::chrono::steady_clock::now() +
                                        std::chrono::milliseconds(death_ms);
            while (client.connected() &&
                   std::chrono::steady_clock::now() < death_deadline)
                std::this_thread::sleep_for(std::chrono::milliseconds(10));

            EXPECT_FALSE(client.connected())
                << "round " << seq << ": client did not notice server death";
            const std::vector<uint8_t> probe = {1, 2, 3};
            std::vector<uint8_t> ignored;
            EXPECT_FALSE(client.raw().send_flat("after-death", "echo", {},
                                                std::string_view{}, probe));
            ASSERT_NE(client.raw().connection(), nullptr);
            EXPECT_EQ(client.raw().connection()->lastSendError(), RpcError::CONN_CLOSED);

            client.shutdown();
            // 旧段残留，等下一轮 helper 的 reclaim_stale_segment 回收
            EXPECT_EQ(count_shm_segments(prefix), 1)
                << "round " << seq << ": dead server's segment should linger for reclaim";

            const Sample now = have_base ? sample_settled(base) : sample_stable(5);
            if (!have_base)
            {
                base = now;
                have_base = true;
            }
            else
            {
                EXPECT_EQ(now.fds, base.fds) << "round " << seq;
                EXPECT_EQ(now.threads, base.threads) << "round " << seq;
            }
        }
        unlink(notify.c_str());
        ++rounds;
    } while (std::chrono::steady_clock::now() < deadline || rounds < 3);

    unlink_shm_prefix(prefix);
    EXPECT_EQ(count_shm_segments(prefix), 0);
    EXPECT_GE(rounds, 3);
#else
    GTEST_SKIP() << "soak helper not configured at build time";
#endif
}
