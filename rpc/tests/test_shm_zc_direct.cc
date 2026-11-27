// test_shm_zc_direct.cc — P1-4a：FlatBuffers 直接构建在 SHM ring 内（双向）
//
// 测什么：
//   1. ShmClientZc → ShmServerZc → 响应的完整往返，payload 逐字节一致；覆盖
//      字符串/向量的对齐边界、大帧、以及多帧累计超过 ring 容量后的环尾跳过
//      与 PAD 帧（builder 反向构建留下的空隙）。
//   2. LCZ_SHM_DISABLE_DIRECT_WRITE=1 强制堆 builder 回退路径，往返结果一致。
// 不测什么：并发 send（见 test_shm_concurrency.cc）、跨进程内存序
//          （见 test_shm_memory_order.cc）、PAD 帧的通道级语义
//          （见 test_shm_channel.cc 第 11 节）。

#include <gtest/gtest.h>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <map>
#include <mutex>
#include <string>
#include <thread>
#include <vector>
#include <unistd.h>

#include "src/client/shm_client_zc.hpp"
#include "src/server/shm_server_zc.hpp"

using lcz_rpc::BaseConnection;
using lcz_rpc::BaseMessage;
using lcz_rpc::MessageFactory;
using lcz_rpc::RespCode;
using lcz_rpc::RpcRequest;
using lcz_rpc::RpcResponse;
using lcz_rpc::ShmClientZc;
using lcz_rpc::ShmServerZc;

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
