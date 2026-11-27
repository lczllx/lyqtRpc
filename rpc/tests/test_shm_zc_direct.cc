// test_shm_zc_direct.cc — P1-4a/P1-6：FlatBuffers 直接构建在 SHM ring 内（双向）
//
// 测什么：
//   1. ShmClientZc → ShmServerZc → 响应的完整往返，payload 逐字节一致；覆盖
//      字符串/向量的对齐边界、大帧、以及多帧累计超过 ring 容量后的环尾跳过
//      与 PAD 帧（builder 反向构建留下的空隙）。
//   2. LCZ_SHM_DISABLE_DIRECT_WRITE=1 强制堆 builder 回退路径，往返结果一致。
//   3. P1-6 专用 API：setFlatHandler + send_flat 直接传原始字节（非 JSON 载荷），
//      响应经 setFlatResponseHandler 直接映射为 fb::RpcResponse；handler 抛异常
//      或忘记 send 时回 INTERNAL_ERROR，且不影响后续请求。
// 不测什么：并发 send（见 test_shm_concurrency.cc）、跨进程内存序
//          （见 test_shm_memory_order.cc）、PAD 帧的通道级语义
//          （见 test_shm_channel.cc 第 11 节）。

#include <gtest/gtest.h>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdlib>
#include <functional>
#include <map>
#include <mutex>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <vector>
#include <unistd.h>

#include "src/client/shm_client_zc.hpp"
#include "src/server/shm_server_zc.hpp"

using lcz_rpc::BaseConnection;
using lcz_rpc::BaseMessage;
using lcz_rpc::FlatResponseWriter;
using lcz_rpc::MessageFactory;
using lcz_rpc::RespCode;
using lcz_rpc::RpcError;
using lcz_rpc::RpcRequest;
using lcz_rpc::RpcResponse;
using lcz_rpc::ShmClientZc;
using lcz_rpc::ShmServerZc;
using lcz_rpc::ShmZcReader;
namespace fb = lcz_rpc::fb;

namespace
{
    // 测试内临时设置/清除环境变量（构造 client/server 时读取）
    struct ScopedEnv
    {
        explicit ScopedEnv(const char *value) : _name("LCZ_SHM_DISABLE_DIRECT_WRITE")
        {
            if (value)
                setenv(_name, value, 1);
            else
                unsetenv(_name);
        }
        ~ScopedEnv() { unsetenv(_name); }
        const char *_name;
    };

    std::string uniq(const char *kind, const char *tag)
    {
        return std::string("/tmp/lcz_zc_") + kind + "_" + tag + "_" +
               std::to_string(::getpid());
    }

    // 服务端线程从启动到 listen 就绪有调度延迟，固定睡眠在负载下不可靠；
    // connect 失败时服务端没有留下任何状态，可以安全重试。
    bool connect_with_retry(ShmClientZc &client, int timeout_ms = 5000)
    {
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
        while (true)
        {
            client.connect();
            if (client.connected())
                return true;
            if (std::chrono::steady_clock::now() >= deadline)
                return false;
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
    }

    // 起一对 zc server/client，server 把请求 params 原样回显到响应 result，
    // 校验每个 rid 的响应 result 与发送时逐字节一致。
    void run_echo_case(const char *tag, size_t ring_size,
                       const std::vector<size_t> &payload_sizes)
    {
        const std::string path = uniq("notify", tag);
        const std::string shm_prefix =
            "lcz_zc_direct_" + std::string(tag) + "_" + std::to_string(::getpid());
        unlink(path.c_str());

        ShmServerZc server(path, shm_prefix, ring_size, ring_size, 8, 1);
        server.setMessageCallback([](const BaseConnection::ptr &conn, BaseMessage::ptr &msg)
                                  {
            auto req = std::dynamic_pointer_cast<RpcRequest>(msg);
            if (!req)
                return;
            auto resp = MessageFactory::create<RpcResponse>();
            resp->setId(req->rid());
            resp->setRcode(RespCode::SUCCESS);
            resp->setResult(req->params());
            conn->send(resp); });

        std::thread server_thread([&]
                                  { server.start(); });
        std::this_thread::sleep_for(std::chrono::milliseconds(100));

        std::mutex mtx;
        std::condition_variable cv;
        std::map<std::string, std::string> results; // rid → result JSON
        ShmClientZc client(path);
        client.setMessageCallback([&](const BaseConnection::ptr &, BaseMessage::ptr &msg)
                                  {
            auto resp = std::dynamic_pointer_cast<RpcResponse>(msg);
            if (!resp)
                return;
            std::string result_json;
            JSON::serialize(resp->result(), result_json);
            {
                std::lock_guard<std::mutex> lk(mtx);
                results[resp->rid()] = result_json;
            }
            cv.notify_all(); });
        if (!connect_with_retry(client))
        {
            ADD_FAILURE() << "client failed to connect to zc server";
            client.shutdown();
            server.stop();
            server_thread.join();
            unlink(path.c_str());
            return;
        }

        // 一次只放一个请求在途：响应侧 wait 预算是 0（服务端不阻塞等环），
        // 一次性灌入全部请求时响应可能堆积超过 ring 容量而被静默丢弃，
        // 那是设计语义不是 bug。窗口化发送让往返校验只依赖数据正确性。
        std::map<std::string, std::string> expected;
        for (size_t i = 0; i < payload_sizes.size(); ++i)
        {
            Json::Value params;
            params["seq"] = static_cast<int>(i);
            params["payload"] = std::string(payload_sizes[i],
                                            static_cast<char>('a' + i % 26));
            std::string expected_json;
            JSON::serialize(params, expected_json);

            auto req = MessageFactory::create<RpcRequest>();
            req->setId("zc-" + std::to_string(i));
            req->setMethod("echo");
            req->setParams(params);
            expected[req->rid()] = expected_json;
            const std::string rid = req->rid();

            if (!client.send(req))
            {
                ADD_FAILURE() << "send failed, seq=" << i << " payload=" << payload_sizes[i];
                break;
            }
            std::unique_lock<std::mutex> lk(mtx);
            if (!cv.wait_until(lk,
                               std::chrono::system_clock::now() + std::chrono::seconds(10),
                               [&]
                               { return results.count(rid) > 0; }))
            {
                ADD_FAILURE() << "response timeout, seq=" << i
                              << " payload=" << payload_sizes[i];
                break;
            }
        }

        for (const auto &[rid, want] : expected)
        {
            auto it = results.find(rid);
            if (it == results.end())
            {
                ADD_FAILURE() << "missing response for " << rid;
                continue;
            }
            EXPECT_EQ(it->second, want) << "payload mismatch for " << rid;
        }

        client.shutdown();
        server.stop();
        server_thread.join();
        unlink(path.c_str());
    }
}

// 直接写路径：含对齐边界的小帧 + 10 个 7KB 帧累计超过 64KB ring，
// 迫使写位置绕过环尾（跳过帧 + PAD 帧）
TEST(ShmZcDirectTest, DirectWriteRoundtripWithWrap)
{
    ScopedEnv enable(nullptr); // 确保未被外部环境强制回退
    const std::vector<size_t> sizes = {1, 2, 3, 7, 8, 9, 63, 64, 65, 1000,
                                       7000, 7000, 7000, 7000, 7000,
                                       7000, 7000, 7000, 7000, 7000};
    run_echo_case("direct", 64 * 1024, sizes);
}

// 回退路径：强制跳过 ring 内构建，走堆 builder + write_request/write_response
TEST(ShmZcDirectTest, HeapFallbackRoundtrip)
{
    ScopedEnv disable("1");
    const std::vector<size_t> sizes = {0, 1, 63, 64, 65, 1024, 5000};
    run_echo_case("fallback", 64 * 1024, sizes);
}

// ---- P1-6：FlatHandler / send_flat 专用零拷贝 API ----

namespace
{
    struct FlatResponseRec
    {
        std::string id;
        int rcode = -1;
        std::vector<uint8_t> result;
    };

    // 一对 zc server/client：server 用用例给定的 flat handler，client 把
    // 每条 flat 响应按 id 收进 map。析构负责停线程与清理 socket 文件。
    class FlatHarness
    {
    public:
        FlatHarness(const char *tag, size_t ring_size, ShmServerZc::FlatHandler handler)
            : _path(uniq("flat_notify", tag)),
              _shm_prefix("lcz_zc_flat_" + std::string(tag) + "_" + std::to_string(::getpid())),
              _server(_path, _shm_prefix, ring_size, ring_size, 8, 1)
        {
            _server.setFlatHandler(std::move(handler));
            _server_thread = std::thread([this]
                                         { _server.start(); });

            _client = std::make_unique<ShmClientZc>(_path);
            _client->setFlatResponseHandler([this](const fb::RpcResponse &resp)
                                            {
                FlatResponseRec rec;
                rec.id = ShmZcReader::strval(resp.id());
                rec.rcode = resp.rcode();
                if (resp.result())
                    rec.result.assign(resp.result()->begin(), resp.result()->end());
                {
                    std::lock_guard<std::mutex> lk(_mtx);
                    _got[rec.id] = std::move(rec);
                }
                _cv.notify_all(); });
        }

        bool connect() { return connect_with_retry(*_client); }
        ShmClientZc &client() { return *_client; }

        bool wait_for(std::string_view id, FlatResponseRec &out, int timeout_ms = 5000)
        {
            std::unique_lock<std::mutex> lk(_mtx);
            // 用 system_clock：libstdc++ 对 steady_clock 的 wait_until 会走
            // pthread_cond_clockwait，旧版 TSan 不拦截它，会把正常的
            // "等待时释放锁" 误报成 double lock + 一批数据竞争。
            if (!_cv.wait_until(lk,
                                std::chrono::system_clock::now() + std::chrono::milliseconds(timeout_ms),
                                [&]
                                { return _got.count(std::string(id)) > 0; }))
                return false;
            out = _got.at(std::string(id));
            return true;
        }

        ~FlatHarness()
        {
            if (_client)
                _client->shutdown();
            _server.stop();
            if (_server_thread.joinable())
                _server_thread.join();
            unlink(_path.c_str());
        }

    private:
        std::string _path;
        std::string _shm_prefix;
        ShmServerZc _server;
        std::thread _server_thread;
        std::unique_ptr<ShmClientZc> _client;
        std::mutex _mtx;
        std::condition_variable _cv;
        std::map<std::string, FlatResponseRec> _got;
    };
}

// 原始字节（含非法 JSON / 非 UTF-8）经 send_flat 直达 handler 并原样回显；
// handler 抛异常或忘记 send 时客户端收到 INTERNAL_ERROR，且后续请求仍可处理。
TEST(ShmZcFlatHandlerTest, RawBytesAndErrorIsolation)
{
    ScopedEnv enable(nullptr); // 确保走 ring 内直写
    FlatHarness h("raw", 64 * 1024,
                  [](const fb::RpcRequest &req, FlatResponseWriter &resp)
                  {
                      const std::string method = ShmZcReader::strval(req.method());
                      if (method == "boom")
                          throw std::runtime_error("handler boom");
                      if (method == "nosend")
                          return;
                      if (req.params())
                          resp.set_result(std::span<const uint8_t>(req.params()->data(),
                                                                   req.params()->size()));
                      resp.send();
                  });
    ASSERT_TRUE(h.connect());

    const uint8_t raw[] = {0xFF, 0x00, 0xFE, 0x7B, 0x22, 0x80, 0x7F, 0x01, 0xC3};
    struct Case
    {
        std::string id;
        std::string method;
        std::vector<uint8_t> payload;
        int rcode;
        bool echo;
    };
    const std::vector<Case> cases = {
        {"raw-1", "echo", std::vector<uint8_t>(std::begin(raw), std::end(raw)),
         static_cast<int>(RespCode::SUCCESS), true},
        {"boom-1", "boom", {}, static_cast<int>(RespCode::INTERNAL_ERROR), false},
        {"nosend-1", "nosend", {}, static_cast<int>(RespCode::INTERNAL_ERROR), false},
        {"raw-2", "echo", std::vector<uint8_t>{'a', 'b', 'c'},
         static_cast<int>(RespCode::SUCCESS), true},
    };

    for (const auto &c : cases)
    {
        ASSERT_TRUE(h.client().send_flat(c.id, c.method, "trace", "span",
                                         std::span<const uint8_t>(c.payload.data(),
                                                                  c.payload.size())))
            << c.id;
        FlatResponseRec rec;
        ASSERT_TRUE(h.wait_for(c.id, rec)) << "no response for " << c.id;
        EXPECT_EQ(rec.rcode, c.rcode) << c.id;
        if (c.echo)
            EXPECT_EQ(rec.result, c.payload) << c.id;
        else
            EXPECT_TRUE(rec.result.empty()) << c.id;
    }

    // 单帧超过 ring 容量：send_flat 拒绝并给出不可重试错误
    std::vector<uint8_t> huge(64 * 1024 + 100, 0x41);
    EXPECT_FALSE(h.client().send_flat("too-big", "echo", "", "", huge));
    EXPECT_EQ(h.client().connection()->lastSendError(), RpcError::SERVICE_ERROR);
}

// 回退路径（LCZ_SHM_DISABLE_DIRECT_WRITE=1）下 flat 专用 API 结果一致
TEST(ShmZcFlatHandlerTest, HeapFallbackRoundtrip)
{
    ScopedEnv disable("1");
    FlatHarness h("fallback", 64 * 1024,
                  [](const fb::RpcRequest &req, FlatResponseWriter &resp)
                  {
                      if (req.params())
                          resp.set_result(std::span<const uint8_t>(req.params()->data(),
                                                                   req.params()->size()));
                      resp.send();
                  });
    ASSERT_TRUE(h.connect());

    const std::vector<uint8_t> payload = {0x00, 0xFF, 0x10, 0x20};
    ASSERT_TRUE(h.client().send_flat("fb-1", "echo", "t", "s", payload));
    FlatResponseRec rec;
    ASSERT_TRUE(h.wait_for("fb-1", rec));
    EXPECT_EQ(rec.rcode, static_cast<int>(RespCode::SUCCESS));
    EXPECT_EQ(rec.result, payload);
}
