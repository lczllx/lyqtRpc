// test_shm_concurrency.cc — 一个通道/一个 client 上的多线程发送契约
// 测什么：
//   1. 同一 ShmChannel 的请求方向被 N 个线程并发写、单消费者校验：
//      不丢帧、不撕裂、同一写者的帧保持发送顺序。
//   2. 一个 ShmClientProto 被 N 个线程并发 send，服务端 echo，
//      客户端按 rid 收齐 N*M 条响应且 body 回显正确。
//   3. 一个 ShmClientZc 被 N 个线程并发 send_flat（FlatBuffers 直写 ring），
//      服务端 flat echo，按 id 收齐响应且 params 逐字节回显；同一发送者的
//      响应顺序与发送顺序一致。
//   4. 同上但请求环只有 8KB：帧频繁跨环尾回绕、直写 prefix 转 PAD 帧，
//      环满时写路径在预算内等待消费者，仍不丢帧、不错配响应。
//   5. 响应方向的写契约与请求方向对称：N 个线程并发 write_response 到同一个
//      响应环，单消费者校验不丢帧、不撕裂、同一写者保序。
//   6. 关闭 flat 直写（LCZ_SHM_DISABLE_DIRECT_WRITE=1）后的堆 builder 回退
//      路径：并发 send_flat 同样不丢帧、不错配、同一发送者保序。
//   7. 响应方向的 FlatBuffers 直写快路径：N 个线程各自构造 FlatResponseWriter
//      并发写同一个响应环（响应直接构建在 ring 预留区、prefix 写成 PAD 帧），
//      单消费者解析 fb::RpcResponse 校验不丢帧、不重复、不撕裂、id 与 body
//      一致、同一写者保序。
// 说明：写方向靠通道内的方向写锁串行化，跨进程仍是 SPSC；读方向仍是单消费者。
//       ShmServerZc 的每条 client 连接轮询绑定一个 worker，并独占自己的响应环，
//       所以服务器线程模型里同一响应环只有一个写者；响应方向的多生产者是通道
//       API 的合法用法（handler 自己起线程回复），由 5（原始帧）和 7（直写快
//       路径）覆盖。
// 多线程用例应同时在 TSan 构建下跑（build-tsan），跨进程内存序见 test_shm_memory_order.cc。

#include <gtest/gtest.h>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <map>
#include <mutex>
#include <set>
#include <span>
#include <string>
#include <thread>
#include <utility>
#include <vector>
#include <unistd.h>

#include "src/general/shm_channel.hpp"
#include "src/general/message.hpp"
#include "src/client/shm_client_proto.hpp"
#include "src/client/shm_client_zc.hpp"
#include "src/server/shm_server_proto.hpp"
#include "src/server/shm_server_zc.hpp"

using lcz_rpc::MsgType;
using lcz_rpc::ShmChannel;

namespace
{
    // body = "<tid>:<seq>:" + 24 个由 (tid,seq) 决定的字节，用于发现撕裂/串帧
    constexpr size_t kPayload = 24;

    std::string make_body(int tid, int seq)
    {
        std::string body = std::to_string(tid) + ":" + std::to_string(seq) + ":";
        body.append(kPayload, static_cast<char>((tid * 37 + seq) & 0xFF));
        return body;
    }

    // 解析并校验 make_body 的格式；不符合返回 false，tid/seq 只有成功时有效
    bool parse_body(const std::string &body, int &tid, int &seq)
    {
        size_t p1 = body.find(':');
        if (p1 == std::string::npos)
            return false;
        size_t p2 = body.find(':', p1 + 1);
        if (p2 == std::string::npos)
            return false;
        tid = std::atoi(body.substr(0, p1).c_str());
        seq = std::atoi(body.substr(p1 + 1, p2 - p1 - 1).c_str());
        return body == make_body(tid, seq);
    }

    // 回绕用例的混合载荷：小帧制造高频回绕，1KB 帧让环尾空隙频繁整段跳过
    std::string make_sized_body(int tid, int seq)
    {
        std::string body = make_body(tid, seq);
        if (seq % 2 == 1)
            body.append(1024 - body.size(),
                        static_cast<char>((tid * 131 + seq) & 0xFF));
        return body;
    }

    // 从 "t<tid>-<seq>" 形式的响应 id 解析发送者与序号，并校验格式
    bool parse_id(const std::string &id, int &tid, int &seq)
    {
        return std::sscanf(id.c_str(), "t%d-%d", &tid, &seq) == 2 &&
               id == "t" + std::to_string(tid) + "-" + std::to_string(seq);
    }

    // flat 直写开关由 ShmClientZc/ShmServerZc 在构造时读一次，测试里临时改
    // 环境变量必须在对象构造前生效、析构后恢复，避免影响同进程后续用例。
    class ScopedEnv
    {
    public:
        ScopedEnv(const char *name, const char *value) : _name(name)
        {
            if (const char *old = std::getenv(name))
            {
                _had_old = true;
                _old = old;
            }
            setenv(name, value, 1);
        }
        ~ScopedEnv()
        {
            if (_had_old)
                setenv(_name.c_str(), _old.c_str(), 1);
            else
                unsetenv(_name.c_str());
        }
        ScopedEnv(const ScopedEnv &) = delete;
        ScopedEnv &operator=(const ScopedEnv &) = delete;

    private:
        std::string _name;
        std::string _old;
        bool _had_old = false;
    };

    std::string notify_path(const char *tag)
    {
        return "/tmp/lcz_conc_notify_" + std::string(tag) + "_" + std::to_string(getpid());
    }

    std::string shm_name(const char *tag)
    {
        return "/lcz_conc_" + std::string(tag) + "_" + std::to_string(getpid());
    }
}

// 1. 同一通道多线程写：写锁串行化后每一帧完整且只出现一次
TEST(ShmConcurrencyTest, ConcurrentWritersDoNotTearOrLoseFrames)
{
    const std::string name = shm_name("channel");
    shm_unlink(name.c_str());

    ShmChannel ch;
    ASSERT_TRUE(ch.create(name, 16 * 1024, 16 * 1024));

    constexpr int kThreads = 8;
    constexpr int kPerThread = 200;
    constexpr int kTotal = kThreads * kPerThread;

    // ring 只有 16KB，强行制造环满等待和环尾跳过，让并发窗口更大。
    // 生产者共用一个截止时间：写路径一旦被并发破坏，环可能永远排不空，
    // 不能靠单次调用的等待预算把测试拖成小时级（变异检查时实际踩到过）。
    const auto producer_deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    std::atomic<int> write_failures{0};
    std::vector<std::thread> producers;
    producers.reserve(kThreads);
    for (int t = 0; t < kThreads; ++t)
    {
        producers.emplace_back([&ch, &write_failures, producer_deadline, t]
                               {
            for (int seq = 0; seq < kPerThread; ++seq)
            {
                if (std::chrono::steady_clock::now() >= producer_deadline)
                {
                    write_failures.fetch_add(1, std::memory_order_relaxed);
                    return;
                }
                if (!ch.write_request(make_body(t, seq), MsgType::REQ_RPC_PROTO, 500))
                    write_failures.fetch_add(1, std::memory_order_relaxed);
            } });
    }

    int corrupt = 0;
    int duplicate = 0;
    int out_of_order = 0;
    std::set<std::pair<int, int>> seen;
    std::vector<int> last_seq(kThreads, -1);

    std::thread consumer([&]
                         {
        std::string body;
        MsgType type;
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(15);
        while (static_cast<int>(seen.size()) < kTotal &&
               std::chrono::steady_clock::now() < deadline)
        {
            if (!ch.read_request(body, type))
            {
                std::this_thread::yield();
                continue;
            }
            int tid = -1, seq = -1;
            if (type != MsgType::REQ_RPC_PROTO || !parse_body(body, tid, seq) ||
                tid < 0 || tid >= kThreads || seq < 0 || seq >= kPerThread)
            {
                ++corrupt;
                continue;
            }
            // 同一写者的帧必须按 seq 递增出现：写锁不能让后发的帧插到前面
            if (seq <= last_seq[tid])
                ++out_of_order;
            last_seq[tid] = seq;
            if (!seen.emplace(tid, seq).second)
                ++duplicate;
        } });

    for (auto &p : producers)
        p.join();
    consumer.join();

    EXPECT_EQ(write_failures.load(), 0) << "write_request failed before the producer deadline";
    EXPECT_EQ(corrupt, 0) << "torn or malformed frames";
    EXPECT_EQ(duplicate, 0) << "same (tid, seq) observed twice";
    EXPECT_EQ(out_of_order, 0) << "frames of one writer arrived out of order";
    EXPECT_EQ(static_cast<int>(seen.size()), kTotal) << "frames missing";

    ch.destroy();
    shm_unlink(name.c_str());
}

// 5. 响应方向的多生产者：N 个线程并发 write_response（服务端多线程写同一个
//    响应环），单消费者校验不丢帧、不撕裂、同一写者保序。
//    响应写默认 wait=0（避免慢客户端拖住 worker），本用例显式给有界等待预算，
//    否则环满会变成静默丢弃，把写路径问题伪装成"没收到"。
TEST(ShmConcurrencyTest, ConcurrentResponseWritersDoNotTearOrLoseFrames)
{
    const std::string name = shm_name("resp_channel");
    shm_unlink(name.c_str());

    ShmChannel ch;
    ASSERT_TRUE(ch.create(name, 16 * 1024, 16 * 1024));

    constexpr int kThreads = 8;
    constexpr int kPerThread = 200;
    constexpr int kTotal = kThreads * kPerThread;

    // 与请求方向同款：小环制造环满等待和环尾跳过，共用一个截止时间
    // 防止写路径被破坏后测试挂到小时级。
    const auto producer_deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    std::atomic<int> write_failures{0};
    std::vector<std::thread> producers;
    producers.reserve(kThreads);
    for (int t = 0; t < kThreads; ++t)
    {
        producers.emplace_back([&ch, &write_failures, producer_deadline, t]
                               {
            for (int seq = 0; seq < kPerThread; ++seq)
            {
                if (std::chrono::steady_clock::now() >= producer_deadline)
                {
                    write_failures.fetch_add(1, std::memory_order_relaxed);
                    return;
                }
                if (!ch.write_response(make_body(t, seq), MsgType::RSP_RPC_FLAT, 500))
                    write_failures.fetch_add(1, std::memory_order_relaxed);
            } });
    }

    int corrupt = 0;
    int duplicate = 0;
    int out_of_order = 0;
    std::set<std::pair<int, int>> seen;
    std::vector<int> last_seq(kThreads, -1);

    std::thread consumer([&]
                         {
        std::string body;
        MsgType type;
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(15);
        while (static_cast<int>(seen.size()) < kTotal &&
               std::chrono::steady_clock::now() < deadline)
        {
            if (!ch.read_response(body, type))
            {
                std::this_thread::yield();
                continue;
            }
            int tid = -1, seq = -1;
            if (type != MsgType::RSP_RPC_FLAT || !parse_body(body, tid, seq) ||
                tid < 0 || tid >= kThreads || seq < 0 || seq >= kPerThread)
            {
                ++corrupt;
                continue;
            }
            if (seq <= last_seq[tid])
                ++out_of_order;
            last_seq[tid] = seq;
            if (!seen.emplace(tid, seq).second)
                ++duplicate;
        } });

    for (auto &p : producers)
        p.join();
    consumer.join();

    EXPECT_EQ(write_failures.load(), 0) << "write_response failed before the producer deadline";
    EXPECT_EQ(corrupt, 0) << "torn or malformed response frames";
    EXPECT_EQ(duplicate, 0) << "same (tid, seq) observed twice";
    EXPECT_EQ(out_of_order, 0) << "response frames of one writer arrived out of order";
    EXPECT_EQ(static_cast<int>(seen.size()), kTotal) << "response frames missing";

    ch.destroy();
    shm_unlink(name.c_str());
}

// 2. 一个 client 多线程 send：服务端 echo，客户端按 rid 收齐所有响应
TEST(ShmConcurrencyTest, OneClientMultiThreadSendReceivesAllResponses)
{
    const std::string path = notify_path("proto");
    const std::string shm_prefix = "lcz_conc_proto_shm_" + std::to_string(getpid());
    unlink(path.c_str());

    lcz_rpc::ShmServerProto server(path, shm_prefix, 256 * 1024, 256 * 1024, 16, 1);
    server.setMessageCallback([](const lcz_rpc::BaseConnection::ptr &conn,
                                 lcz_rpc::BaseMessage::ptr &msg)
                              {
        auto req = std::dynamic_pointer_cast<lcz_rpc::ProtoRpcRequest>(msg);
        if (!req)
            return;
        auto resp = lcz_rpc::MessageFactory::create<lcz_rpc::ProtoRpcResponse>();
        resp->setId(req->rid());
        resp->setRcode(lcz_rpc::RespCode::SUCCESS);
        resp->setBody(req->body());
        conn->send(resp); });

    std::thread server_thread([&]
                              { server.start(); });
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    std::mutex mtx;
    std::condition_variable cv;
    std::set<std::string> received;
    std::atomic<int> bad_echo{0};

    lcz_rpc::ShmClientProto client(path);
    client.setMessageCallback([&](const lcz_rpc::BaseConnection::ptr &,
                                  lcz_rpc::BaseMessage::ptr &msg)
                              {
        auto resp = std::dynamic_pointer_cast<lcz_rpc::ProtoRpcResponse>(msg);
        if (!resp)
            return;
        // rid 形如 "t<tid>-<seq>"，body 应原样回显
        int tid = -1, seq = -1;
        std::string rid = resp->rid();
        size_t dash = rid.find('-');
        if (dash == std::string::npos || !parse_body(resp->body(), tid, seq) ||
            rid != "t" + std::to_string(tid) + "-" + std::to_string(seq))
        {
            bad_echo.fetch_add(1, std::memory_order_relaxed);
            return;
        }
        std::lock_guard<std::mutex> lk(mtx);
        received.insert(rid);
        cv.notify_all(); });

    client.connect();
    ASSERT_TRUE(client.connected());

    constexpr int kThreads = 8;
    constexpr int kPerThread = 100;
    constexpr int kTotal = kThreads * kPerThread;

    std::atomic<int> send_failures{0};
    std::vector<std::thread> senders;
    senders.reserve(kThreads);
    for (int t = 0; t < kThreads; ++t)
    {
        senders.emplace_back([&, t]
                             {
            for (int seq = 0; seq < kPerThread; ++seq)
            {
                auto req = lcz_rpc::MessageFactory::create<lcz_rpc::ProtoRpcRequest>();
                req->setId("t" + std::to_string(t) + "-" + std::to_string(seq));
                req->setMethod("echo");
                req->setBody(make_body(t, seq));
                if (!client.send(req))
                    send_failures.fetch_add(1, std::memory_order_relaxed);
            } });
    }

    for (auto &s : senders)
        s.join();

    {
        std::unique_lock<std::mutex> lk(mtx);
        EXPECT_TRUE(cv.wait_until(lk, std::chrono::system_clock::now() + std::chrono::seconds(30),
                                  [&]
                                  { return static_cast<int>(received.size()) >= kTotal; }));
    }

    EXPECT_EQ(send_failures.load(), 0);
    EXPECT_EQ(bad_echo.load(), 0) << "response echoed a body that is not ours";
    EXPECT_EQ(static_cast<int>(received.size()), kTotal) << "responses missing";

    client.shutdown();
    server.stop();
    server_thread.join();
    unlink(path.c_str());
}

// 3. 一个 ShmClientZc 多线程 send_flat：请求侧 FlatBuffers 直接写 ring，
//    服务端 flat handler 原样回显 params，客户端按 id 收齐所有响应
TEST(ShmConcurrencyTest, FlatSharedClientMultiThreadSendReceivesAllResponses)
{
    const std::string path = notify_path("flat");
    const std::string shm_prefix = "lcz_conc_flat_shm_" + std::to_string(getpid());
    unlink(path.c_str());

    lcz_rpc::ShmServerZc server(path, shm_prefix, 256 * 1024, 256 * 1024, 16, 1);
    server.setFlatHandler([](const lcz_rpc::fb::RpcRequest &req,
                             lcz_rpc::FlatResponseWriter &resp)
                          {
        if (req.params())
            resp.set_result(std::span<const uint8_t>(req.params()->data(),
                                                     req.params()->size()));
        resp.send(); });

    std::thread server_thread([&]
                              { server.start(); });

    std::mutex mtx;
    std::condition_variable cv;
    std::map<std::string, std::string> received; // id → params
    std::atomic<int> bad_echo{0};
    // 同一发送者的响应必须按发送顺序到达：每个线程顺序 send，
    // 单 worker 服务端按 ring 中帧顺序回包，响应路径也是单消费者。
    std::map<int, int> last_seq;
    std::atomic<int> out_of_order{0};
    std::atomic<int> duplicates{0};

    lcz_rpc::ShmClientZc client(path);
    client.setFlatResponseHandler([&](const lcz_rpc::fb::RpcResponse &resp)
                                  {
        const std::string id = lcz_rpc::ShmZcReader::strval(resp.id());
        std::string params;
        if (resp.result())
            params.assign(resp.result()->begin(), resp.result()->end());
        int tid = -1, seq = -1;
        if (resp.rcode() != static_cast<int>(lcz_rpc::RespCode::SUCCESS) ||
            !parse_body(params, tid, seq) ||
            id != "t" + std::to_string(tid) + "-" + std::to_string(seq))
        {
            bad_echo.fetch_add(1, std::memory_order_relaxed);
            return;
        }
        {
            std::lock_guard<std::mutex> lk(mtx);
            auto it = last_seq.find(tid);
            if (it != last_seq.end() && seq <= it->second)
                out_of_order.fetch_add(1, std::memory_order_relaxed);
            last_seq[tid] = seq;
            if (!received.emplace(id, std::move(params)).second)
                duplicates.fetch_add(1, std::memory_order_relaxed);
        }
        cv.notify_all(); });

    // 服务端线程从启动到 listen 就绪有调度延迟；connect 失败时没有留下状态，
    // 可以安全重试（同 test_shm_zc_direct.cc 的 connect_with_retry）。
    bool connected = false;
    const auto connect_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (!connected && std::chrono::steady_clock::now() < connect_deadline)
    {
        client.connect();
        connected = client.connected();
        if (!connected)
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    ASSERT_TRUE(connected);

    constexpr int kThreads = 8;
    constexpr int kPerThread = 100;
    constexpr int kTotal = kThreads * kPerThread;

    std::atomic<int> send_failures{0};
    std::vector<std::thread> senders;
    senders.reserve(kThreads);
    for (int t = 0; t < kThreads; ++t)
    {
        senders.emplace_back([&, t]
                             {
            for (int seq = 0; seq < kPerThread; ++seq)
            {
                const std::string body = make_body(t, seq);
                const std::span<const uint8_t> params(
                    reinterpret_cast<const uint8_t *>(body.data()), body.size());
                if (!client.send_flat("t" + std::to_string(t) + "-" + std::to_string(seq),
                                      "echo", "", "", params))
                    send_failures.fetch_add(1, std::memory_order_relaxed);
            } });
    }

    for (auto &s : senders)
        s.join();

    {
        std::unique_lock<std::mutex> lk(mtx);
        EXPECT_TRUE(cv.wait_until(lk, std::chrono::system_clock::now() + std::chrono::seconds(30),
                                  [&]
                                  { return static_cast<int>(received.size()) >= kTotal; }));
    }

    int mismatched = 0;
    for (int t = 0; t < kThreads; ++t)
        for (int seq = 0; seq < kPerThread; ++seq)
        {
            const std::string id = "t" + std::to_string(t) + "-" + std::to_string(seq);
            auto it = received.find(id);
            if (it == received.end() || it->second != make_body(t, seq))
                ++mismatched;
        }

    EXPECT_EQ(send_failures.load(), 0);
    EXPECT_EQ(bad_echo.load(), 0) << "flat response id/body mismatch";
    EXPECT_EQ(out_of_order.load(), 0) << "flat responses of one sender arrived out of order";
    EXPECT_EQ(duplicates.load(), 0) << "duplicate flat responses";
    EXPECT_EQ(mismatched, 0) << "flat response params missing or torn";
    EXPECT_EQ(static_cast<int>(received.size()), kTotal) << "flat responses missing";

    client.shutdown();
    server.stop();
    server_thread.join();
    unlink(path.c_str());
}

// 4. 请求环只有 8KB 时的 send_flat 并发：1KB 帧装满环后频繁跨环尾回绕，
//    直写 builder 的 prefix 空隙写成 PAD 帧，环满时写路径要有界等待消费者。
//    响应环单独给 256KB：服务端写响应 wait=0，响应环不能成为本用例的丢包源。
TEST(ShmConcurrencyTest, FlatSharedClientSmallRingWrapsUnderConcurrency)
{
    const std::string path = notify_path("flat_wrap");
    const std::string shm_prefix = "lcz_conc_flat_wrap_shm_" + std::to_string(getpid());
    unlink(path.c_str());

    constexpr size_t kReqRing = 8 * 1024;
    constexpr size_t kRespRing = 256 * 1024;
    lcz_rpc::ShmServerZc server(path, shm_prefix, kReqRing, kRespRing, 16, 1);
    server.setFlatHandler([](const lcz_rpc::fb::RpcRequest &req,
                             lcz_rpc::FlatResponseWriter &resp)
                          {
        if (req.params())
            resp.set_result(std::span<const uint8_t>(req.params()->data(),
                                                     req.params()->size()));
        resp.send(); });

    std::thread server_thread([&]
                              { server.start(); });

    std::mutex mtx;
    std::condition_variable cv;
    std::map<std::string, std::string> received; // id → params
    std::atomic<int> bad_echo{0};
    std::map<int, int> last_seq;
    std::atomic<int> out_of_order{0};
    std::atomic<int> duplicates{0};

    lcz_rpc::ShmClientZc client(path);
    client.setFlatResponseHandler([&](const lcz_rpc::fb::RpcResponse &resp)
                                  {
        const std::string id = lcz_rpc::ShmZcReader::strval(resp.id());
        std::string params;
        if (resp.result())
            params.assign(resp.result()->begin(), resp.result()->end());
        int tid = -1, seq = -1;
        if (resp.rcode() != static_cast<int>(lcz_rpc::RespCode::SUCCESS) ||
            !parse_id(id, tid, seq))
        {
            bad_echo.fetch_add(1, std::memory_order_relaxed);
            return;
        }
        {
            std::lock_guard<std::mutex> lk(mtx);
            auto it = last_seq.find(tid);
            if (it != last_seq.end() && seq <= it->second)
                out_of_order.fetch_add(1, std::memory_order_relaxed);
            last_seq[tid] = seq;
            if (!received.emplace(id, std::move(params)).second)
                duplicates.fetch_add(1, std::memory_order_relaxed);
        }
        cv.notify_all(); });

    bool connected = false;
    const auto connect_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (!connected && std::chrono::steady_clock::now() < connect_deadline)
    {
        client.connect();
        connected = client.connected();
        if (!connected)
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    ASSERT_TRUE(connected);

    constexpr int kThreads = 8;
    constexpr int kPerThread = 50;
    constexpr int kTotal = kThreads * kPerThread;

    std::atomic<int> send_failures{0};
    // 8KB 环在 8 个写者下会频繁触发 100ms 写入预算，慢机器（如 TSan 构建）
    // 上单次发送可能超时；send_flat 失败时帧未发布，重试安全。
    const auto send_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(60);
    std::vector<std::thread> senders;
    senders.reserve(kThreads);
    for (int t = 0; t < kThreads; ++t)
    {
        senders.emplace_back([&, t]
                             {
            for (int seq = 0; seq < kPerThread; ++seq)
            {
                const std::string body = make_sized_body(t, seq);
                const std::span<const uint8_t> params(
                    reinterpret_cast<const uint8_t *>(body.data()), body.size());
                const std::string id = "t" + std::to_string(t) + "-" + std::to_string(seq);
                while (!client.send_flat(id, "echo", "", "", params))
                {
                    if (std::chrono::steady_clock::now() >= send_deadline)
                    {
                        send_failures.fetch_add(1, std::memory_order_relaxed);
                        return;
                    }
                    std::this_thread::sleep_for(std::chrono::microseconds(200));
                }
            } });
    }

    for (auto &s : senders)
        s.join();

    {
        std::unique_lock<std::mutex> lk(mtx);
        EXPECT_TRUE(cv.wait_until(lk, std::chrono::system_clock::now() + std::chrono::seconds(60),
                                  [&]
                                  { return static_cast<int>(received.size()) >= kTotal; }));
    }

    int mismatched = 0;
    for (int t = 0; t < kThreads; ++t)
        for (int seq = 0; seq < kPerThread; ++seq)
        {
            const std::string id = "t" + std::to_string(t) + "-" + std::to_string(seq);
            auto it = received.find(id);
            if (it == received.end() || it->second != make_sized_body(t, seq))
                ++mismatched;
        }

    EXPECT_EQ(send_failures.load(), 0);
    EXPECT_EQ(bad_echo.load(), 0) << "flat response id/rcode malformed";
    EXPECT_EQ(out_of_order.load(), 0) << "wrapped-ring responses of one sender out of order";
    EXPECT_EQ(duplicates.load(), 0) << "duplicate wrapped-ring responses";
    EXPECT_EQ(mismatched, 0) << "wrapped-ring response params missing or torn";
    EXPECT_EQ(static_cast<int>(received.size()), kTotal) << "flat responses missing";

    client.shutdown();
    server.stop();
    server_thread.join();
    unlink(path.c_str());
}

// 6. flat 直写关闭时的堆 builder 回退路径：请求在堆上序列化后整帧拷入 ring。
//    直写路径的回绕/PAD 契约由 3/4 覆盖，这里覆盖回退分支在并发下的 ID 匹配、
//    逐字节回显与同一发送者保序。开关在 client/server 构造时读取，所以必须在
//    构造前设置（ScopedEnv 在用例结束时恢复）。
TEST(ShmConcurrencyTest, FlatSharedClientHeapFallbackUnderConcurrency)
{
    ScopedEnv disable_direct("LCZ_SHM_DISABLE_DIRECT_WRITE", "1");

    const std::string path = notify_path("flat_heap");
    const std::string shm_prefix = "lcz_conc_flat_heap_shm_" + std::to_string(getpid());
    unlink(path.c_str());

    lcz_rpc::ShmServerZc server(path, shm_prefix, 256 * 1024, 256 * 1024, 16, 1);
    server.setFlatHandler([](const lcz_rpc::fb::RpcRequest &req,
                             lcz_rpc::FlatResponseWriter &resp)
                          {
        if (req.params())
            resp.set_result(std::span<const uint8_t>(req.params()->data(),
                                                     req.params()->size()));
        resp.send(); });

    std::thread server_thread([&]
                              { server.start(); });

    std::mutex mtx;
    std::condition_variable cv;
    std::map<std::string, std::string> received; // id → params
    std::atomic<int> bad_echo{0};
    std::map<int, int> last_seq;
    std::atomic<int> out_of_order{0};
    std::atomic<int> duplicates{0};

    lcz_rpc::ShmClientZc client(path);
    client.setFlatResponseHandler([&](const lcz_rpc::fb::RpcResponse &resp)
                                  {
        const std::string id = lcz_rpc::ShmZcReader::strval(resp.id());
        std::string params;
        if (resp.result())
            params.assign(resp.result()->begin(), resp.result()->end());
        int tid = -1, seq = -1;
        if (resp.rcode() != static_cast<int>(lcz_rpc::RespCode::SUCCESS) ||
            !parse_body(params, tid, seq) ||
            id != "t" + std::to_string(tid) + "-" + std::to_string(seq))
        {
            bad_echo.fetch_add(1, std::memory_order_relaxed);
            return;
        }
        {
            std::lock_guard<std::mutex> lk(mtx);
            auto it = last_seq.find(tid);
            if (it != last_seq.end() && seq <= it->second)
                out_of_order.fetch_add(1, std::memory_order_relaxed);
            last_seq[tid] = seq;
            if (!received.emplace(id, std::move(params)).second)
                duplicates.fetch_add(1, std::memory_order_relaxed);
        }
        cv.notify_all(); });

    bool connected = false;
    const auto connect_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (!connected && std::chrono::steady_clock::now() < connect_deadline)
    {
        client.connect();
        connected = client.connected();
        if (!connected)
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    ASSERT_TRUE(connected);
    // 结构证据：send_flat 的直写分支以 _direct_write 为条件，而它在构造时
    // 由该开关决定；开关为真 ⇒ 本用例所有请求都走堆 builder + flat_write_body。
    EXPECT_TRUE(lcz_rpc::flat_direct_write_disabled());

    constexpr int kThreads = 8;
    constexpr int kPerThread = 60;
    constexpr int kTotal = kThreads * kPerThread;

    std::atomic<int> send_failures{0};
    const auto send_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(60);
    std::vector<std::thread> senders;
    senders.reserve(kThreads);
    for (int t = 0; t < kThreads; ++t)
    {
        senders.emplace_back([&, t]
                             {
            for (int seq = 0; seq < kPerThread; ++seq)
            {
                const std::string body = make_body(t, seq);
                const std::span<const uint8_t> params(
                    reinterpret_cast<const uint8_t *>(body.data()), body.size());
                const std::string id = "t" + std::to_string(t) + "-" + std::to_string(seq);
                while (!client.send_flat(id, "echo", "", "", params))
                {
                    if (std::chrono::steady_clock::now() >= send_deadline)
                    {
                        send_failures.fetch_add(1, std::memory_order_relaxed);
                        return;
                    }
                    std::this_thread::sleep_for(std::chrono::microseconds(200));
                }
            } });
    }

    for (auto &s : senders)
        s.join();

    {
        std::unique_lock<std::mutex> lk(mtx);
        EXPECT_TRUE(cv.wait_until(lk, std::chrono::system_clock::now() + std::chrono::seconds(60),
                                  [&]
                                  { return static_cast<int>(received.size()) >= kTotal; }));
    }

    int mismatched = 0;
    for (int t = 0; t < kThreads; ++t)
        for (int seq = 0; seq < kPerThread; ++seq)
        {
            const std::string id = "t" + std::to_string(t) + "-" + std::to_string(seq);
            auto it = received.find(id);
            if (it == received.end() || it->second != make_body(t, seq))
                ++mismatched;
        }

    EXPECT_EQ(send_failures.load(), 0);
    EXPECT_EQ(bad_echo.load(), 0) << "heap-fallback response id/body mismatch";
    EXPECT_EQ(out_of_order.load(), 0) << "heap-fallback responses of one sender out of order";
    EXPECT_EQ(duplicates.load(), 0) << "duplicate heap-fallback responses";
    EXPECT_EQ(mismatched, 0) << "heap-fallback response params missing or torn";
    EXPECT_EQ(static_cast<int>(received.size()), kTotal) << "heap-fallback responses missing";

    client.shutdown();
    server.stop();
    server_thread.join();
    unlink(path.c_str());
}

// 7. 响应方向的直写快路径：N 个线程各自构造 FlatResponseWriter，并发写同一个
//    响应环。每条响应都在 reserve_response 的预留区里直接构建，反向构建留下的
//    prefix 空隙由 commit_at 写成 PAD 帧；单消费者解析 fb::RpcResponse 校验。
//    64KB 环 + 1KB 混合帧：帧在环上反复回绕，预留区远大于在途帧（8 个写者各 1
//    帧），正常流量都走直写分支；环满/等待超时导致预留失败时实现会回退堆
//    builder，帧同样不发布半帧，重试安全。
TEST(ShmConcurrencyTest, ConcurrentFlatResponseWritersKeepFastPathIntact)
{
    const std::string name = shm_name("resp_flat_direct");
    shm_unlink(name.c_str());

    ShmChannel ch;
    ASSERT_TRUE(ch.create(name, 64 * 1024, 64 * 1024));

    constexpr int kThreads = 8;
    constexpr int kPerThread = 100;
    constexpr int kTotal = kThreads * kPerThread;

    const auto producer_deadline = std::chrono::steady_clock::now() + std::chrono::seconds(60);
    std::atomic<int> write_failures{0};
    std::vector<std::thread> producers;
    producers.reserve(kThreads);
    for (int t = 0; t < kThreads; ++t)
    {
        producers.emplace_back([&ch, &write_failures, producer_deadline, t]
                               {
            for (int seq = 0; seq < kPerThread; ++seq)
            {
                const std::string body = make_sized_body(t, seq);
                const std::string id = "t" + std::to_string(t) + "-" + std::to_string(seq);
                bool sent = false;
                while (!sent)
                {
                    // FlatResponseWriter::send() 只发一次：失败时帧未发布，
                    // 用新的 writer 重试是安全的。
                    lcz_rpc::FlatResponseWriter writer(ch, /*direct_write=*/true, 500);
                    writer.set_id(id);
                    writer.set_result(std::span<const uint8_t>(
                        reinterpret_cast<const uint8_t *>(body.data()), body.size()));
                    sent = writer.send();
                    if (!sent && std::chrono::steady_clock::now() >= producer_deadline)
                    {
                        write_failures.fetch_add(1, std::memory_order_relaxed);
                        return;
                    }
                }
            } });
    }

    int corrupt = 0, duplicate = 0, out_of_order = 0;
    std::set<std::pair<int, int>> seen;
    std::vector<int> last_seq(kThreads, -1);

    std::thread consumer([&]
                         {
        std::string body;
        MsgType type;
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(90);
        while (static_cast<int>(seen.size()) < kTotal &&
               std::chrono::steady_clock::now() < deadline)
        {
            if (!ch.read_response(body, type))
            {
                std::this_thread::yield();
                continue;
            }
            if (type != MsgType::RSP_RPC_FLAT)
            {
                ++corrupt;
                continue;
            }
            // read_response 已把 body 拷出 ring，按 FlatBuffer 校验后逐字段比对
            lcz_rpc::ShmZcReader reader(std::span<const char>(body.data(), body.size()));
            auto *resp = reader.as<lcz_rpc::fb::RpcResponse>();
            if (!resp)
            {
                ++corrupt;
                continue;
            }
            std::string result;
            if (resp->result())
                result.assign(resp->result()->begin(), resp->result()->end());
            int tid = -1, seq = -1;
            const std::string id = lcz_rpc::ShmZcReader::strval(resp->id());
            if (!parse_id(id, tid, seq) ||
                tid < 0 || tid >= kThreads || seq < 0 || seq >= kPerThread ||
                result != make_sized_body(tid, seq))
            {
                ++corrupt;
                continue;
            }
            if (seq <= last_seq[tid])
                ++out_of_order;
            last_seq[tid] = seq;
            if (!seen.emplace(tid, seq).second)
                ++duplicate;
        } });

    for (auto &p : producers)
        p.join();
    consumer.join();

    EXPECT_EQ(write_failures.load(), 0) << "write_response failed before the producer deadline";
    EXPECT_EQ(corrupt, 0) << "torn, malformed, or id/body-mismatched flat responses";
    EXPECT_EQ(duplicate, 0) << "same (tid, seq) observed twice";
    EXPECT_EQ(out_of_order, 0) << "flat responses of one writer arrived out of order";
    EXPECT_EQ(static_cast<int>(seen.size()), kTotal) << "flat responses missing";

    ch.destroy();
    shm_unlink(name.c_str());
}
