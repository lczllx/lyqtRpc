// ==================================================================
// shm_benchmark_matrix_client.cc — P2 性能矩阵客户端
//
// 四条路径：
//   json        ShmClient + JSON 序列化（G1）
//   proto       ShmClientProto，reserve + SerializeToArray 直写（G2）
//   flat        ShmClientZc + send_flat / FlatResponseHandler（G3）
//   flat-heap   同 flat，但 LCZ_SHM_DISABLE_DIRECT_WRITE=1，堆 builder 回退（G3-before）
//
// 两种并发模型：
//   thread      每线程一个 client（真并发；主对比用）
//   shared      所有线程共用一个 client（通道写锁串行化；只做语义说明）
//
// 用法: shm_benchmark_matrix_client <path> <mode> <payload> <threads> <duration_s> <warmup_s>
// 延迟采样:
//   LCZ_MATRIX_LATENCY_SAMPLE=all|1 记录每个成功请求，N(≥2) 每 N 个记录 1 个，
//   默认 8。LCZ_MATRIX_LATENCY_CAP 覆盖每线程采样向量容量（默认 1M，全量 4M）。
//   容量在预热前预留，溢出只计数不扩容，丢弃数打印在 stderr 的 lat_dropped。
//
// 输出: stdout 一行 CSV；stderr 人类可读摘要。
//   CSV,path,mode,payload,threads,wall_ms,ok,fail,send_fail,resp_timeout,qps,p50,p99,p999,
//   alloc_per_req,wr_frames,wr_bytes,rd_frames,rd_bytes,pad_frames,
//   pad_bytes,tail_skips,heap_frames,heap_bytes,fallbacks,notify_errors,
//   user_ms,sys_ms
// ==================================================================
#include "bench_alloc_counter.h"
#include "src/client/shm_client.hpp"
#include "src/client/shm_client_proto.hpp"
#include "src/client/shm_client_zc.hpp"
#include "src/general/detail.hpp"
#include "src/general/log_system/lcz_log.h"

#include <sys/resource.h>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <mutex>
#include <span>
#include <string>
#include <thread>
#include <vector>

namespace
{
    using Clock = std::chrono::steady_clock;

    constexpr const char *kNotifyJson = "lcz_shm_matrix_json_notify";
    constexpr const char *kNotifyProto = "lcz_shm_matrix_proto_notify";
    constexpr const char *kNotifyFlat = "lcz_shm_matrix_flat_notify";

    struct Args
    {
        std::string path = "flat";
        std::string mode = "thread";
        size_t payload = 16;
        int threads = 1;
        int duration = 10;
        int warmup = 2;
    };

    // 每 N 个成功请求采样 1 个延迟，默认 N=8；LCZ_MATRIX_LATENCY_SAMPLE=all
    // （或 1）记录全量。向量容量在预热开始前一次性预留，测量窗口内不再扩容，
    // 避免统计本身污染"每请求堆分配次数"；达到上限后停止记录并在 stderr
    // 报告丢弃数，同样是为了不改动测量窗口内的分配行为。
    uint64_t g_latency_sample = 8;
    size_t g_latency_cap = 1u << 20;
    std::atomic<uint64_t> g_latency_dropped{0};

    void configure_latency()
    {
        if (const char *v = std::getenv("LCZ_MATRIX_LATENCY_SAMPLE"))
        {
            const std::string s(v);
            g_latency_sample = s == "all" ? 1 : std::strtoull(v, nullptr, 10);
            if (g_latency_sample == 0)
                g_latency_sample = 8;
        }
        // 全量模式默认容量 ×4（16MB/线程），够 20 万 QPS × 10 秒 × 8 线程；
        // 极端吞吐仍溢出时宁可丢弃并报告，也不在测量窗口内扩容。
        g_latency_cap = g_latency_sample == 1 ? (size_t{1} << 22) : (size_t{1} << 20);
        if (const char *v = std::getenv("LCZ_MATRIX_LATENCY_CAP"))
        {
            const uint64_t cap = std::strtoull(v, nullptr, 10);
            if (cap > 0)
                g_latency_cap = static_cast<size_t>(cap);
        }
    }

    struct Sample
    {
        std::vector<uint32_t> us;
        uint64_t ok = 0;
        uint64_t fail = 0;
        // 失败分两类记：写路径拒绝（send/send_flat 返回 false）与 5s 响应
        // 超时。连接失败只计入 fail，因此 fail > send_fail + timeout 说明
        // 是连接阶段失败，而不是测量窗口内的请求失败。
        uint64_t send_fail = 0;
        uint64_t timeout = 0;
    };

    enum class RoundResult
    {
        Ok,
        SendFail,
        Timeout,
    };

    class SpinBarrier
    {
    public:
        explicit SpinBarrier(int total) : _total(total) {}
        void wait()
        {
            _arrived.fetch_add(1, std::memory_order_acq_rel);
            while (_arrived.load(std::memory_order_acquire) < _total)
                std::this_thread::yield();
        }

    private:
        std::atomic<int> _arrived{0};
        int _total;
    };

    template <typename Round>
    void measure_loop(Clock::time_point deadline, bool measure, Sample &s, Round &&round)
    {
        while (Clock::now() < deadline)
        {
            auto t1 = Clock::now();
            const RoundResult r = round("echo");
            auto t2 = Clock::now();
            if (!measure)
                continue;
            if (r != RoundResult::Ok)
            {
                ++s.fail;
                if (r == RoundResult::SendFail)
                    ++s.send_fail;
                else
                    ++s.timeout;
                // 失败路径别空转烧满一个核，干扰同机其它线程的延迟
                std::this_thread::sleep_for(std::chrono::microseconds(100));
                continue;
            }
            ++s.ok;
            if (g_latency_sample == 1 || (s.ok % g_latency_sample) == 0)
            {
                if (s.us.size() < g_latency_cap)
                    s.us.push_back(static_cast<uint32_t>(
                        std::chrono::duration_cast<std::chrono::microseconds>(t2 - t1).count()));
                else
                    g_latency_dropped.fetch_add(1, std::memory_order_relaxed);
            }
        }
    }

    // ---------- 计数器 / CPU 快照与汇总 ----------

    struct ProfileSnap
    {
        uint64_t wr_frames = 0, wr_bytes = 0;
        uint64_t rd_frames = 0, rd_bytes = 0;
        uint64_t pad_frames = 0, pad_bytes = 0;
        uint64_t tail_skips = 0;
        uint64_t heap_frames = 0, heap_bytes = 0;
        uint64_t fallbacks = 0, notify_errors = 0;
    };

    ProfileSnap snap_profile()
    {
        auto &p = lcz_rpc::shm_profile();
        ProfileSnap s;
        s.wr_frames = p.write_copy_frames.load(std::memory_order_relaxed);
        s.wr_bytes = p.write_copy_bytes.load(std::memory_order_relaxed);
        s.rd_frames = p.read_copy_frames.load(std::memory_order_relaxed);
        s.rd_bytes = p.read_copy_bytes.load(std::memory_order_relaxed);
        s.pad_frames = p.pad_frames.load(std::memory_order_relaxed);
        s.pad_bytes = p.pad_bytes.load(std::memory_order_relaxed);
        s.tail_skips = p.tail_skips.load(std::memory_order_relaxed);
        s.heap_frames = p.heap_flat_frames.load(std::memory_order_relaxed);
        s.heap_bytes = p.heap_flat_bytes.load(std::memory_order_relaxed);
        s.fallbacks = p.fallbacks.load(std::memory_order_relaxed);
        s.notify_errors = p.notify_errors.load(std::memory_order_relaxed);
        return s;
    }

    struct CpuSnap
    {
        double user_ms = 0;
        double sys_ms = 0;
    };

    CpuSnap snap_cpu()
    {
        struct rusage ru
        {
        };
        getrusage(RUSAGE_SELF, &ru);
        return {ru.ru_utime.tv_sec * 1000.0 + ru.ru_utime.tv_usec / 1000.0,
                ru.ru_stime.tv_sec * 1000.0 + ru.ru_stime.tv_usec / 1000.0};
    }

    double pct(const std::vector<uint32_t> &sorted, double p)
    {
        if (sorted.empty())
            return 0;
        size_t i = static_cast<size_t>(p * static_cast<double>(sorted.size()));
        if (i >= sorted.size())
            i = sorted.size() - 1;
        return sorted[i];
    }

    // 线程模式与共享模式共用：wall/CPU/分配与计数器都在测量窗口内取差。
    void emit(const Args &a, const std::vector<Sample> &samples,
              int64_t wall_ms, double user_ms, double sys_ms, uint64_t alloc_delta,
              const ProfileSnap &p0, const ProfileSnap &p1)
    {
        uint64_t ok = 0, fail = 0, send_fail = 0, timeout = 0;
        std::vector<uint32_t> all;
        for (auto &s : samples)
        {
            ok += s.ok;
            fail += s.fail;
            send_fail += s.send_fail;
            timeout += s.timeout;
            all.insert(all.end(), s.us.begin(), s.us.end());
        }
        std::sort(all.begin(), all.end());
        const auto p50 = pct(all, 0.50), p99 = pct(all, 0.99), p999 = pct(all, 0.999);
        // QPS 以每线程测量窗口（duration）计：wall 里还包含 shutdown 等待
        // 响应线程 epoll 500ms 超时的时间，不是吞吐窗口。
        const double qps = ok / static_cast<double>(a.duration > 0 ? a.duration : 1);
        const double alloc_per_req = ok > 0 ? static_cast<double>(alloc_delta) / ok : 0.0;

        std::cout << "CSV," << a.path << ',' << a.mode << ',' << a.payload << ',' << a.threads
                  << ',' << wall_ms << ',' << ok << ',' << fail
                  << ',' << send_fail << ',' << timeout << ',' << qps
                  << ',' << p50 << ',' << p99 << ',' << p999
                  << ',' << alloc_per_req
                  << ',' << (p1.wr_frames - p0.wr_frames)
                  << ',' << (p1.wr_bytes - p0.wr_bytes)
                  << ',' << (p1.rd_frames - p0.rd_frames)
                  << ',' << (p1.rd_bytes - p0.rd_bytes)
                  << ',' << (p1.pad_frames - p0.pad_frames)
                  << ',' << (p1.pad_bytes - p0.pad_bytes)
                  << ',' << (p1.tail_skips - p0.tail_skips)
                  << ',' << (p1.heap_frames - p0.heap_frames)
                  << ',' << (p1.heap_bytes - p0.heap_bytes)
                  << ',' << (p1.fallbacks - p0.fallbacks)
                  << ',' << (p1.notify_errors - p0.notify_errors)
                  << ',' << user_ms << ',' << sys_ms
                  << std::endl;
        std::cerr << "[matrix] path=" << a.path << " mode=" << a.mode
                  << " payload=" << a.payload << " threads=" << a.threads
                  << " wall=" << wall_ms << "ms qps=" << static_cast<uint64_t>(qps)
                  << " ok=" << ok << " fail=" << fail
                  << " send_fail=" << send_fail << " timeout=" << timeout
                  << " p50=" << p50 << "us p99=" << p99 << "us p999=" << p999 << "us"
                  << " alloc/req=" << alloc_per_req
                  << " wr_copies=" << (p1.wr_frames - p0.wr_frames)
                  << " rd_copies=" << (p1.rd_frames - p0.rd_frames)
                  << " heap_frames=" << (p1.heap_frames - p0.heap_frames)
                  << " fallbacks=" << (p1.fallbacks - p0.fallbacks)
                  << " sample_every=" << g_latency_sample
                  << " lat_dropped=" << g_latency_dropped.load()
                  << std::endl;
    }

    // ---------- thread 模式：每线程独立 client ----------

    void run_json(const Args &a, const std::string &payload, int idx, Sample &s, SpinBarrier &bar)
    {
        s.us.reserve(g_latency_cap);
        const std::string rid = "bench-" + std::to_string(idx);
        lcz_rpc::ShmClient client(kNotifyJson);
        std::mutex mtx;
        std::condition_variable cv;
        bool got = false;

        client.setMessageCallback([&](const lcz_rpc::BaseConnection::ptr &,
                                      lcz_rpc::BaseMessage::ptr &msg)
                                  {
            auto resp = std::dynamic_pointer_cast<lcz_rpc::RpcResponse>(msg);
            if (!resp)
                return;
            std::lock_guard<std::mutex> lk(mtx);
            if (resp->rid() == rid)
            {
                got = true;
                cv.notify_one();
            } });
        client.connect();
        if (!client.connected())
        {
            s.fail = 1;
            bar.wait();
            return;
        }

        Json::Value params;
        params["data"] = payload;
        auto round = [&](const char *method) -> RoundResult
        {
            auto req = lcz_rpc::MessageFactory::create<lcz_rpc::RpcRequest>();
            {
                std::lock_guard<std::mutex> lk(mtx);
                got = false;
            }
            req->setId(rid);
            req->setMsgType(lcz_rpc::MsgType::REQ_RPC);
            req->setMethod(method);
            req->setParams(params);
            if (!client.send(req))
                return RoundResult::SendFail;
            std::unique_lock<std::mutex> lk(mtx);
            return cv.wait_for(lk, std::chrono::seconds(5), [&]
                               { return got; })
                       ? RoundResult::Ok
                       : RoundResult::Timeout;
        };
        measure_loop(Clock::now() + std::chrono::seconds(a.warmup), false, s, round);
        bar.wait();
        // 预热结束、测量开始：通知服务端把统计基线移到这一刻
        round("__measure_mark");
        measure_loop(Clock::now() + std::chrono::seconds(a.duration), true, s, round);
        client.shutdown();
    }

    void run_proto(const Args &a, const std::string &payload, int idx, Sample &s, SpinBarrier &bar)
    {
        s.us.reserve(g_latency_cap);
        const std::string rid = "bench-" + std::to_string(idx);
        lcz_rpc::ShmClientProto client(kNotifyProto);
        std::mutex mtx;
        std::condition_variable cv;
        bool got = false;

        client.setMessageCallback([&](const lcz_rpc::BaseConnection::ptr &,
                                      lcz_rpc::BaseMessage::ptr &msg)
                                  {
            auto resp = std::dynamic_pointer_cast<lcz_rpc::ProtoRpcResponse>(msg);
            if (!resp)
                return;
            std::lock_guard<std::mutex> lk(mtx);
            if (resp->rid() == rid)
            {
                got = true;
                cv.notify_one();
            } });
        client.connect();
        if (!client.connected())
        {
            s.fail = 1;
            bar.wait();
            return;
        }

        auto round = [&](const char *method) -> RoundResult
        {
            auto req = lcz_rpc::MessageFactory::create<lcz_rpc::ProtoRpcRequest>();
            {
                std::lock_guard<std::mutex> lk(mtx);
                got = false;
            }
            req->setId(rid);
            req->setMsgType(lcz_rpc::MsgType::REQ_RPC_PROTO);
            req->setMethod(method);
            req->setBody(payload);
            if (!client.send(req))
                return RoundResult::SendFail;
            std::unique_lock<std::mutex> lk(mtx);
            return cv.wait_for(lk, std::chrono::seconds(5), [&]
                               { return got; })
                       ? RoundResult::Ok
                       : RoundResult::Timeout;
        };
        measure_loop(Clock::now() + std::chrono::seconds(a.warmup), false, s, round);
        bar.wait();
        // 预热结束、测量开始：通知服务端把统计基线移到这一刻
        round("__measure_mark");
        measure_loop(Clock::now() + std::chrono::seconds(a.duration), true, s, round);
        client.shutdown();
    }

    void run_flat(const Args &a, const std::string &payload, int idx, Sample &s, SpinBarrier &bar)
    {
        s.us.reserve(g_latency_cap);
        const std::string rid = "bench-" + std::to_string(idx);
        const std::span<const uint8_t> bytes(
            reinterpret_cast<const uint8_t *>(payload.data()), payload.size());
        lcz_rpc::ShmClientZc client(kNotifyFlat);
        std::mutex mtx;
        std::condition_variable cv;
        bool got = false;

        client.setFlatResponseHandler([&](const lcz_rpc::fb::RpcResponse &resp)
                                      {
            if (lcz_rpc::ShmZcReader::strview(resp.id()) != rid)
                return;
            std::lock_guard<std::mutex> lk(mtx);
            got = true;
            cv.notify_one(); });
        client.connect();
        if (!client.connected())
        {
            s.fail = 1;
            bar.wait();
            return;
        }

        auto round = [&](const char *method) -> RoundResult
        {
            {
                std::lock_guard<std::mutex> lk(mtx);
                got = false;
            }
            if (!client.send_flat(rid, method, "", "", bytes))
                return RoundResult::SendFail;
            std::unique_lock<std::mutex> lk(mtx);
            return cv.wait_for(lk, std::chrono::seconds(5), [&]
                               { return got; })
                       ? RoundResult::Ok
                       : RoundResult::Timeout;
        };
        measure_loop(Clock::now() + std::chrono::seconds(a.warmup), false, s, round);
        bar.wait();
        // 预热结束、测量开始：通知服务端把统计基线移到这一刻
        round("__measure_mark");
        measure_loop(Clock::now() + std::chrono::seconds(a.duration), true, s, round);
        client.shutdown();
    }

    // ---------- shared 模式：所有线程共用一个 client ----------

    struct SharedSlots
    {
        std::vector<std::string> rid;
        std::vector<bool> done;
        std::mutex mtx;
        std::condition_variable cv;

        explicit SharedSlots(int n) : rid(static_cast<size_t>(n)), done(static_cast<size_t>(n), true)
        {
            for (int i = 0; i < n; ++i)
                rid[static_cast<size_t>(i)] = "bench-shared-" + std::to_string(i);
        }
    };

    template <typename Round>
    void run_shared_slot(const Args &a, Sample &s, SpinBarrier &bar, Round round)
    {
        s.us.reserve(g_latency_cap);
        measure_loop(Clock::now() + std::chrono::seconds(a.warmup), false, s, round);
        bar.wait();
        // 预热结束、测量开始：通知服务端把统计基线移到这一刻
        round("__measure_mark");
        measure_loop(Clock::now() + std::chrono::seconds(a.duration), true, s, round);
    }

    void run_shared_json(const Args &a, const std::string &payload)
    {
        SharedSlots slots(a.threads);
        lcz_rpc::ShmClient client(kNotifyJson);
        client.setMessageCallback([&](const lcz_rpc::BaseConnection::ptr &,
                                      lcz_rpc::BaseMessage::ptr &msg)
                                  {
            auto resp = std::dynamic_pointer_cast<lcz_rpc::RpcResponse>(msg);
            if (!resp)
                return;
            std::lock_guard<std::mutex> lk(slots.mtx);
            for (size_t i = 0; i < slots.rid.size(); ++i)
                if (!slots.done[i] && slots.rid[i] == resp->rid())
                {
                    slots.done[i] = true;
                    slots.cv.notify_all();
                    break;
                } });
        client.connect();
        if (!client.connected())
        {
            std::cerr << "[matrix] shared client connect failed" << std::endl;
            return;
        }

        std::vector<Sample> samples(static_cast<size_t>(a.threads));
        std::vector<std::thread> ths;
        SpinBarrier bar(a.threads + 1); // 主线程也参与：与 thread 模式同一起跑线
        Json::Value params;
        params["data"] = payload;
        for (int t = 0; t < a.threads; ++t)
        {
            ths.emplace_back([&, t]()
                             {
                auto round = [&, t](const char *method) -> RoundResult {
                    {
                        std::lock_guard<std::mutex> lk(slots.mtx);
                        slots.done[static_cast<size_t>(t)] = false;
                    }
                    auto req = lcz_rpc::MessageFactory::create<lcz_rpc::RpcRequest>();
                    req->setId(slots.rid[static_cast<size_t>(t)]);
                    req->setMsgType(lcz_rpc::MsgType::REQ_RPC);
                    req->setMethod(method);
                    req->setParams(params);
                    if (!client.send(req))
                        return RoundResult::SendFail;
                    std::unique_lock<std::mutex> lk(slots.mtx);
                    return slots.cv.wait_for(lk, std::chrono::seconds(5), [&] {
                        return slots.done[static_cast<size_t>(t)];
                    }) ? RoundResult::Ok : RoundResult::Timeout;
                };
                run_shared_slot(a, samples[static_cast<size_t>(t)], bar, round); });
        }

        bar.wait();
        const auto t0 = Clock::now();
        const auto cpu0 = snap_cpu();
        const auto alloc0 = lcz_bench::alloc_count();
        const auto prof0 = snap_profile();
        for (auto &th : ths)
            th.join();
        const auto t1 = Clock::now();
        const auto cpu1 = snap_cpu();
        const auto alloc1 = lcz_bench::alloc_count();
        const auto prof1 = snap_profile();
        client.shutdown();
        emit(a, samples,
             std::chrono::duration_cast<std::chrono::milliseconds>(t1 - t0).count(),
             cpu1.user_ms - cpu0.user_ms, cpu1.sys_ms - cpu0.sys_ms,
             alloc1 - alloc0, prof0, prof1);
    }

    void run_shared_flat(const Args &a, const std::string &payload)
    {
        SharedSlots slots(a.threads);
        const std::span<const uint8_t> bytes(
            reinterpret_cast<const uint8_t *>(payload.data()), payload.size());
        lcz_rpc::ShmClientZc client(kNotifyFlat);
        client.setFlatResponseHandler([&](const lcz_rpc::fb::RpcResponse &resp)
                                      {
            const std::string_view id = lcz_rpc::ShmZcReader::strview(resp.id());
            std::lock_guard<std::mutex> lk(slots.mtx);
            for (size_t i = 0; i < slots.rid.size(); ++i)
                if (!slots.done[i] && slots.rid[i] == id)
                {
                    slots.done[i] = true;
                    slots.cv.notify_all();
                    break;
                } });
        client.connect();
        if (!client.connected())
        {
            std::cerr << "[matrix] shared client connect failed" << std::endl;
            return;
        }

        std::vector<Sample> samples(static_cast<size_t>(a.threads));
        std::vector<std::thread> ths;
        SpinBarrier bar(a.threads + 1);
        for (int t = 0; t < a.threads; ++t)
        {
            ths.emplace_back([&, t]()
                             {
                auto round = [&, t](const char *method) -> RoundResult {
                    {
                        std::lock_guard<std::mutex> lk(slots.mtx);
                        slots.done[static_cast<size_t>(t)] = false;
                    }
                    const auto id = slots.rid[static_cast<size_t>(t)];
                    if (!client.send_flat(id, method, "", "", bytes))
                        return RoundResult::SendFail;
                    std::unique_lock<std::mutex> lk(slots.mtx);
                    return slots.cv.wait_for(lk, std::chrono::seconds(5), [&] {
                        return slots.done[static_cast<size_t>(t)];
                    }) ? RoundResult::Ok : RoundResult::Timeout;
                };
                run_shared_slot(a, samples[static_cast<size_t>(t)], bar, round); });
        }

        bar.wait();
        const auto t0 = Clock::now();
        const auto cpu0 = snap_cpu();
        const auto alloc0 = lcz_bench::alloc_count();
        const auto prof0 = snap_profile();
        for (auto &th : ths)
            th.join();
        const auto t1 = Clock::now();
        const auto cpu1 = snap_cpu();
        const auto alloc1 = lcz_bench::alloc_count();
        const auto prof1 = snap_profile();
        client.shutdown();
        emit(a, samples,
             std::chrono::duration_cast<std::chrono::milliseconds>(t1 - t0).count(),
             cpu1.user_ms - cpu0.user_ms, cpu1.sys_ms - cpu0.sys_ms,
             alloc1 - alloc0, prof0, prof1);
    }

} // namespace

int main(int argc, char *argv[])
{
    Args a;
    if (argc > 1)
        a.path = argv[1];
    if (argc > 2)
        a.mode = argv[2];
    if (argc > 3)
        a.payload = std::strtoull(argv[3], nullptr, 10);
    if (argc > 4)
        a.threads = std::atoi(argv[4]);
    if (argc > 5)
        a.duration = std::atoi(argv[5]);
    if (argc > 6)
        a.warmup = std::atoi(argv[6]);

    const bool flat_heap = (a.path == "flat-heap");
    if (flat_heap)
    {
        // 客户端侧也关掉 ring 内直写；服务端由脚本用同一环境变量启动
        ::setenv("LCZ_SHM_DISABLE_DIRECT_WRITE", "1", 1);
    }
    lcz::LoggerManager::getInstance().rootLogger()->setLevel(lcz::LogLevel::value::ERROR);
    configure_latency();

    if (a.mode == "shared")
    {
        if (a.path == "json")
            run_shared_json(a, std::string(a.payload, 'x'));
        else if (a.path == "flat" || flat_heap)
            run_shared_flat(a, std::string(a.payload, 'x'));
        else
        {
            std::cerr << "shared 模式只支持 json / flat / flat-heap" << std::endl;
            return 2;
        }
        return 0;
    }

    // thread 模式：每线程一个 client，真并发
    const std::string payload(a.payload, 'x');
    std::vector<Sample> samples(static_cast<size_t>(a.threads));
    std::vector<std::thread> ths;
    SpinBarrier bar(a.threads + 1); // 主线程也参与，屏障返回时所有线程预热完毕

    for (int t = 0; t < a.threads; ++t)
    {
        ths.emplace_back([&, t]()
                         {
            Sample &s = samples[static_cast<size_t>(t)];
            if (a.path == "json")
                run_json(a, payload, t, s, bar);
            else if (a.path == "proto")
                run_proto(a, payload, t, s, bar);
            else
                run_flat(a, payload, t, s, bar); });
    }

    bar.wait();
    const auto t0 = Clock::now();
    const auto cpu0 = snap_cpu();
    const auto alloc0 = lcz_bench::alloc_count();
    const auto prof0 = snap_profile();

    for (auto &th : ths)
        th.join();

    const auto t1 = Clock::now();
    const auto cpu1 = snap_cpu();
    const auto alloc1 = lcz_bench::alloc_count();
    const auto prof1 = snap_profile();

    emit(a, samples,
         std::chrono::duration_cast<std::chrono::milliseconds>(t1 - t0).count(),
         cpu1.user_ms - cpu0.user_ms, cpu1.sys_ms - cpu0.sys_ms,
         alloc1 - alloc0, prof0, prof1);

    uint64_t ok = 0;
    for (auto &s : samples)
        ok += s.ok;
    return ok > 0 ? 0 : 1;
}
