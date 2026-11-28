// test_shm_zero_copy_path.cc — 零拷贝写/读路径的通道级验收（加固计划 §7）
//
// 与其它 SHM 测试的分工：
//   test_shm_channel.cc     通道原语：reserve/commit 负例、FrameLease 生命周期、
//                           PAD 帧语义、通知职责
//   test_shm_zc_adaptor.cc  适配层：RingBufAllocator、FlatBuffers 上界、ShmZcReader
//   test_shm_zc_direct.cc   端到端：client/server 直写往返 + 堆回退
//   test_shm_fault.cc       故障注入：崩溃/半写/满环/通知丢失
// 本文件只补上面没有的组合：
//   1. 通道级 Flat 直写往返，用指针相等证明读端看到的就是 builder 写进 ring
//      的那块内存（0 拷贝，而不是“拷贝后字节相同”）；
//   2. 坏 FlatBuffer（截断/垃圾/长度不足/空 body）被 verifier 拒绝，lease
//      正常释放，后续帧不受影响；
//   3. 直写越界抛 bad_alloc 后不发布半帧，回退发布的帧可读；
//   4. 接近 ring 容量的载荷往返，超容量 reserve 立即失败；
//   5. Flat（含 PAD）与 Proto reservation 两种写法的环尾回绕；
//   6. fork + exec 独立进程（exec 丢掉继承的 mmap）跨地址空间往返；
//   7. Flat 端到端路径的进程退出：服务端销毁后客户端在预算内判死，
//      send_flat 返回 CONN_CLOSED，而不是挂死或写进无人消费的 ring。

#include <gtest/gtest.h>
#include <chrono>
#include <condition_variable>
#include <cstring>
#include <map>
#include <memory>
#include <mutex>
#include <span>
#include <string>
#include <string_view>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>
#include <vector>

#include "flatbuffers/flatbuffers.h"
#include "rpc_message_generated.h"
#include "src/client/shm_client_zc.hpp"
#include "src/general/shm_channel.hpp"
#include "src/general/shm_zc_adaptor.hpp"
#include "src/server/shm_server_zc.hpp"

using lcz_rpc::MsgType;
using lcz_rpc::RingBufAllocator;
using lcz_rpc::RpcError;
using lcz_rpc::ShmChannel;
using lcz_rpc::ShmZcReader;
namespace fb = lcz_rpc::fb;

namespace
{
    // 带 pid 的名字，避免 ctest 并行跑用例时互相踩段
    std::string unique_name(const char *tag)
    {
        return std::string("/lcz_zero_copy_") + tag + "_" + std::to_string(::getpid());
    }

    struct FlatBuilt
    {
        size_t prefix = 0;      // 反向构建留下的起始空隙（PAD 帧长度）
        size_t size = 0;        // builder 输出字节数
        const char *ptr = nullptr; // builder 输出在 ring 内的地址
    };

    // 在预留区里直接构建 RpcRequest（与生产写路径相同的步骤）
    FlatBuilt build_request_in_reservation(ShmChannel::WriteReservation &res,
                                           std::string_view id, std::string_view method,
                                           std::span<const uint8_t> params)
    {
        std::span<char> body = res.body();
        std::span<char> arena = lcz_rpc::flat_arena(body);
        RingBufAllocator alloc(arena);
        flatbuffers::FlatBufferBuilder builder(arena.size(), &alloc, false, 8);
        auto fid = lcz_rpc::flat_create_string(builder, id);
        auto fmethod = lcz_rpc::flat_create_string(builder, method);
        auto ftrace = lcz_rpc::flat_create_string(builder, "");
        auto fspan = lcz_rpc::flat_create_string(builder, "");
        auto fparams = lcz_rpc::flat_create_bytes(builder, params);
        builder.Finish(fb::CreateRpcRequest(builder, fid, fmethod, ftrace, fspan, fparams));

        FlatBuilt out;
        out.size = builder.GetSize();
        out.ptr = reinterpret_cast<const char *>(builder.GetBufferPointer());
        out.prefix = static_cast<size_t>(out.ptr - body.data());
        return out;
    }

    // 堆上构建一个合法 RpcRequest，返回整帧字节（坏帧用例的“好帧”对照）
    std::string build_request_body(std::string_view id, std::string_view method,
                                   std::span<const uint8_t> params)
    {
        flatbuffers::FlatBufferBuilder builder(256);
        auto fid = lcz_rpc::flat_create_string(builder, id);
        auto fmethod = lcz_rpc::flat_create_string(builder, method);
        auto ftrace = lcz_rpc::flat_create_string(builder, "");
        auto fspan = lcz_rpc::flat_create_string(builder, "");
        auto fparams = lcz_rpc::flat_create_bytes(builder, params);
        builder.Finish(fb::CreateRpcRequest(builder, fid, fmethod, ftrace, fspan, fparams));
        return std::string(reinterpret_cast<const char *>(builder.GetBufferPointer()),
                           builder.GetSize());
    }

    bool connect_with_retry(lcz_rpc::ShmClientZc &client, int timeout_ms = 5000)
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
}

// 1. 直写往返 + 0 拷贝证明：lease body 与 builder 输出是 ring 内同一块内存
TEST(ShmZeroCopyPathTest, FlatDirectWriteIsZeroCopy)
{
    const std::string name = unique_name("flat_zero_copy");
    shm_unlink(name.c_str());
    ShmChannel ch;
    ASSERT_TRUE(ch.create(name, 64 * 1024, 64 * 1024));

    const std::string id = "zc-flat-1";
    const std::string method = "echo";
    const std::vector<uint8_t> params = {0x00, 0xFF, 0x7B, 0x22, 0x80, 0x01};
    const size_t bound =
        lcz_rpc::flat_request_bound(id.size(), method.size(), 0, 0, params.size());

    auto res = ch.reserve_request(bound + 16, 0);
    ASSERT_TRUE(res.has_value());
    const FlatBuilt built = build_request_in_reservation(*res, id, method, params);
    ASSERT_TRUE(res->commit_at(built.prefix, built.size, MsgType::REQ_RPC_FLAT));

    auto lease = ch.try_read_request_view();
    ASSERT_TRUE(lease.has_value());
    EXPECT_EQ(lease->type(), MsgType::REQ_RPC_FLAT);
    // 0 拷贝：读端视图与 builder 的输出指向 ring 内同一地址、长度一致
    EXPECT_EQ(lease->body().data(), built.ptr);
    EXPECT_EQ(lease->body().size(), built.size);

    ShmZcReader reader(lease->body());
    const auto *req = reader.as<fb::RpcRequest>();
    ASSERT_NE(req, nullptr);
    EXPECT_EQ(ShmZcReader::strval(req->id()), id);
    EXPECT_EQ(ShmZcReader::strval(req->method()), method);
    ASSERT_NE(req->params(), nullptr);
    EXPECT_EQ(std::vector<uint8_t>(req->params()->begin(), req->params()->end()), params);

    lease->release();
    // release 后 ring 可继续复用
    ASSERT_TRUE(ch.write_request("after-release", MsgType::REQ_RPC_PROTO));
    std::string body;
    MsgType type;
    ASSERT_TRUE(ch.read_request(body, type));
    EXPECT_EQ(body, "after-release");
    EXPECT_EQ(type, MsgType::REQ_RPC_PROTO);

    ch.destroy();
    shm_unlink(name.c_str());
}

// 2. 坏 FlatBuffer：verifier 拒绝且不越界读；lease 正常释放；后续帧不受影响
TEST(ShmZeroCopyPathTest, MalformedFlatFramesAreRejectedThenRecover)
{
    const std::string name = unique_name("flat_malformed");
    shm_unlink(name.c_str());
    ShmChannel ch;
    ASSERT_TRUE(ch.create(name, 64 * 1024, 64 * 1024));

    const std::string valid =
        build_request_body("mal-ok", "echo", std::vector<uint8_t>{1, 2, 3});
    // 坏帧长度都取 8 的倍数：ring 对帧 body 不保证对齐，而 FlatBuffers 要求
    // 对齐访问。合法流量里 FlatBuffers 的输出长度恒为 8 的倍数，对齐因此保持；
    // 这里用奇数长度差一个对齐的帧会让后面的“好帧”也错位，那是另一个问题
    // （非 Flat 帧后接 Flat 帧时的对齐缺口），不应混进 verifier 拒绝逻辑的验收。
    const std::vector<std::string> bad = {
        valid.substr(0, (valid.size() / 2) & ~size_t(7)), // 截断：嵌套数据越过 body 边界
        std::string(64, '\xAB'),                          // 垃圾：root offset 指向缓冲区外
        std::string("\xFF\xFF\xFF\x7F\x00\x00\x00\x00", 8), // 伪造 root offset，越界
        std::string(),                                    // 空 body
    };

    for (const auto &body : bad)
    {
        ASSERT_TRUE(ch.write_request(body, MsgType::REQ_RPC_FLAT, 0));
        auto lease = ch.try_read_request_view();
        ASSERT_TRUE(lease.has_value()) << "body size=" << body.size();
        EXPECT_EQ(lease->body_view().size(), body.size());
        ShmZcReader reader(lease->body());
        EXPECT_EQ(reader.as<fb::RpcRequest>(), nullptr) << "body size=" << body.size();
        lease->release();
    }

    // verifier 拒绝坏帧后，同一方向的后续合法帧必须照常可读
    ASSERT_TRUE(ch.write_request(valid, MsgType::REQ_RPC_FLAT, 0));
    auto lease = ch.try_read_request_view();
    ASSERT_TRUE(lease.has_value());
    ShmZcReader reader(lease->body());
    const auto *req = reader.as<fb::RpcRequest>();
    ASSERT_NE(req, nullptr);
    EXPECT_EQ(ShmZcReader::strval(req->id()), "mal-ok");
    lease->release();

    ch.destroy();
    shm_unlink(name.c_str());
}

// 3. 上界估小/预留区不足：builder 抛 bad_alloc，预留 abort 不发布半帧；
//    回退（堆 builder + write_request）的帧照常可读
TEST(ShmZeroCopyPathTest, BuilderOverflowPublishesNothingThenFallbackReads)
{
    const std::string name = unique_name("flat_oom");
    shm_unlink(name.c_str());
    ShmChannel ch;
    ASSERT_TRUE(ch.create(name, 64 * 1024, 64 * 1024));

    auto res = ch.reserve_request(64, 0);
    ASSERT_TRUE(res.has_value());
    {
        std::span<char> arena = lcz_rpc::flat_arena(res->body());
        ASSERT_FALSE(arena.empty());
        RingBufAllocator alloc(arena);
        // 整个 arena 一次性分给 builder，200B 字符串必然触发第二次分配
        flatbuffers::FlatBufferBuilder builder(arena.size(), &alloc, false, 8);
        EXPECT_THROW(builder.CreateString(std::string(200, 'x')), std::bad_alloc);
    }
    res->abort();

    // 没有半帧发布
    std::string body;
    MsgType type;
    EXPECT_FALSE(ch.read_request(body, type));

    // 回退路径：堆 builder 构建后 write_request，内容可读且 verifier 通过
    const std::vector<uint8_t> params = {'f', 'b', 0x00, 0xFF};
    const std::string flat = build_request_body("fallback-1", "echo", params);
    ASSERT_TRUE(ch.write_request(flat, MsgType::REQ_RPC_FLAT, 0));
    auto lease = ch.try_read_request_view();
    ASSERT_TRUE(lease.has_value());
    ShmZcReader reader(lease->body());
    const auto *req = reader.as<fb::RpcRequest>();
    ASSERT_NE(req, nullptr);
    EXPECT_EQ(ShmZcReader::strval(req->id()), "fallback-1");
    ASSERT_NE(req->params(), nullptr);
    EXPECT_EQ(std::vector<uint8_t>(req->params()->begin(), req->params()->end()), params);
    lease->release();

    ch.destroy();
    shm_unlink(name.c_str());
}

// 4. 大载荷：接近 ring 容量（60KB payload / 64KB ring）可往返；超容量立即失败
TEST(ShmZeroCopyPathTest, LargePayloadNearCapacityAndOversize)
{
    const std::string name = unique_name("flat_large");
    shm_unlink(name.c_str());
    ShmChannel ch;
    ASSERT_TRUE(ch.create(name, 64 * 1024, 64 * 1024));

    const size_t payload_len = 60 * 1000;
    std::vector<uint8_t> params(payload_len);
    for (size_t i = 0; i < payload_len; ++i)
        params[i] = static_cast<uint8_t>((i * 31 + 7) & 0xFF);

    const std::string id = "large-1";
    const std::string method = "echo";
    const size_t bound =
        lcz_rpc::flat_request_bound(id.size(), method.size(), 0, 0, params.size());
    auto res = ch.reserve_request(bound + 16, 0);
    ASSERT_TRUE(res.has_value());
    const FlatBuilt built = build_request_in_reservation(*res, id, method, params);
    ASSERT_TRUE(res->commit_at(built.prefix, built.size, MsgType::REQ_RPC_FLAT));

    auto lease = ch.try_read_request_view();
    ASSERT_TRUE(lease.has_value());
    EXPECT_EQ(lease->body().data(), built.ptr);
    ShmZcReader reader(lease->body());
    const auto *req = reader.as<fb::RpcRequest>();
    ASSERT_NE(req, nullptr);
    ASSERT_NE(req->params(), nullptr);
    ASSERT_EQ(req->params()->size(), payload_len);
    EXPECT_EQ(std::memcmp(req->params()->data(), params.data(), payload_len), 0);
    lease->release();

    // 超过 ring 容量的单帧：预留立即失败（重试不会变好）
    EXPECT_FALSE(ch.reserve_request(ch.req_capacity() + 1, 0).has_value());

    ch.destroy();
    shm_unlink(name.c_str());
}

// 5. 环尾回绕：Flat 直写（含 PAD 帧）与 Proto reservation 交替写，
//    总字节数超过 2 倍 ring 容量，全部按序读回且内容一致
TEST(ShmZeroCopyPathTest, FlatPadAndProtoReservationSurviveWrap)
{
    const std::string name = unique_name("flat_wrap");
    shm_unlink(name.c_str());
    const size_t ring_size = 4096;
    ShmChannel ch;
    ASSERT_TRUE(ch.create(name, ring_size, ring_size));

    for (int i = 0; i < 40; ++i)
    {
        const size_t len = 96 + (static_cast<size_t>(i) * 53) % 192;
        const std::string expect(len, static_cast<char>('A' + i % 26));
        if (i % 2 == 0)
        {
            const std::string id = "wrap-flat-" + std::to_string(i);
            const std::string method = "echo";
            const size_t bound =
                lcz_rpc::flat_request_bound(id.size(), method.size(), 0, 0, len);
            auto res = ch.reserve_request(bound + 16, 0);
            ASSERT_TRUE(res.has_value()) << "i=" << i;
            const FlatBuilt built = build_request_in_reservation(
                *res, id, method,
                std::span<const uint8_t>(reinterpret_cast<const uint8_t *>(expect.data()),
                                         expect.size()));
            ASSERT_TRUE(res->commit_at(built.prefix, built.size, MsgType::REQ_RPC_FLAT))
                << "i=" << i;

            auto lease = ch.try_read_request_view();
            ASSERT_TRUE(lease.has_value()) << "i=" << i;
            EXPECT_EQ(lease->type(), MsgType::REQ_RPC_FLAT);
            ShmZcReader reader(lease->body());
            const auto *req = reader.as<fb::RpcRequest>();
            ASSERT_NE(req, nullptr) << "i=" << i;
            EXPECT_EQ(ShmZcReader::strval(req->id()), id);
            ASSERT_NE(req->params(), nullptr) << "i=" << i;
            EXPECT_EQ(std::string(reinterpret_cast<const char *>(req->params()->data()),
                                  req->params()->size()),
                      expect)
                << "i=" << i;
            lease->release();
        }
        else
        {
            auto res = ch.reserve_request(len, 0);
            ASSERT_TRUE(res.has_value()) << "i=" << i;
            std::memcpy(res->body().data(), expect.data(), len);
            ASSERT_TRUE(res->commit(len, MsgType::REQ_RPC_PROTO)) << "i=" << i;

            std::string body;
            MsgType type;
            ASSERT_TRUE(ch.read_request(body, type)) << "i=" << i;
            EXPECT_EQ(type, MsgType::REQ_RPC_PROTO) << "i=" << i;
            EXPECT_EQ(body, expect) << "i=" << i;
        }
    }

    ch.destroy();
    shm_unlink(name.c_str());
}

// 6. fork + exec：helper 进程 exec 后自己 open 段（不继承 mmap），
//    读到请求视图、verifier 校验、把 params 回显成 RSP_RPC_FLAT
TEST(ShmZeroCopyPathTest, ForkExecIndependentProcess)
{
#ifdef LCZ_ZC_FORK_EXEC_HELPER
    const std::string name = unique_name("fork_exec");
    shm_unlink(name.c_str());
    ShmChannel parent;
    ASSERT_TRUE(parent.create(name, 64 * 1024, 64 * 1024));

    const std::string id = "fork-exec-1";
    const std::string method = "echo";
    const std::vector<uint8_t> params = {0xDE, 0xAD, 0xBE, 0xEF, 0x00, 0x7F};
    const size_t bound =
        lcz_rpc::flat_request_bound(id.size(), method.size(), 0, 0, params.size());
    auto res = parent.reserve_request(bound + 16, 0);
    ASSERT_TRUE(res.has_value());
    const FlatBuilt built = build_request_in_reservation(*res, id, method, params);
    ASSERT_TRUE(res->commit_at(built.prefix, built.size, MsgType::REQ_RPC_FLAT));

    pid_t pid = fork();
    ASSERT_GE(pid, 0);
    if (pid == 0)
    {
        ::execl(LCZ_ZC_FORK_EXEC_HELPER, LCZ_ZC_FORK_EXEC_HELPER, name.c_str(),
                static_cast<char *>(nullptr));
        _exit(127);
    }

    bool got = false;
    bool child_done = false;
    int status = 0;
    std::string echoed_id;
    std::vector<uint8_t> echoed;
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (std::chrono::steady_clock::now() < deadline)
    {
        // 先读响应再看子进程：helper 发布响应后立刻退出，先查 waitpid 会在
        // 读到 ring 里的响应之前就把用例判死。
        auto lease = parent.try_read_response_view();
        if (lease)
        {
            ShmZcReader reader(lease->body());
            const auto *resp = reader.as<fb::RpcResponse>();
            if (resp)
            {
                echoed_id = ShmZcReader::strval(resp->id());
                if (resp->result())
                    echoed.assign(resp->result()->begin(), resp->result()->end());
                got = true;
            }
            lease->release();
            if (got)
                break;
        }

        if (child_done)
            break; // 子进程已退出且 ring 里没有更多响应：收尸

        if (waitpid(pid, &status, WNOHANG) == pid)
        {
            // 响应与退出之间的可见性由进程退出保证；再读一轮 ring 后收尾
            child_done = true;
            continue;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }

    if (!child_done)
    {
        if (got)
            waitpid(pid, &status, 0); // 已拿到响应，等 helper 正常退出
        else
        {
            kill(pid, SIGKILL);
            waitpid(pid, &status, 0);
        }
    }

    ASSERT_TRUE(WIFEXITED(status)) << "helper status=" << status;
    EXPECT_EQ(WEXITSTATUS(status), 0) << "helper failed at stage " << WEXITSTATUS(status);
    ASSERT_TRUE(got) << "no response from exec'd helper";
    EXPECT_EQ(echoed_id, id);
    EXPECT_EQ(echoed, params);

    parent.destroy();
    shm_unlink(name.c_str());
#else
    GTEST_SKIP() << "fork+exec helper not configured at build time";
#endif
}

// 7. 进程退出（端到端 Flat 路径）：服务端对象销毁（撤 ready + 销毁段）后，
//    客户端后台线程必须在 500ms 轮询预算内判死；之后的 send_flat 返回
//    CONN_CLOSED，而不是挂死或写进无人消费的 ring
TEST(ShmZeroCopyPathTest, ClientDetectsServerDeathOnFlatPath)
{
    const std::string path = "/tmp/lcz_zero_copy_notify_" + std::to_string(::getpid());
    const std::string shm_prefix = "lcz_zero_copy_srv_" + std::to_string(::getpid());
    unlink(path.c_str());

    std::mutex mtx;
    std::condition_variable cv;
    std::map<std::string, std::vector<uint8_t>> results;

    auto client = std::make_unique<lcz_rpc::ShmClientZc>(path);
    client->setFlatResponseHandler([&](const fb::RpcResponse &resp)
                                   {
        std::vector<uint8_t> bytes;
        if (resp.result())
            bytes.assign(resp.result()->begin(), resp.result()->end());
        {
            std::lock_guard<std::mutex> lk(mtx);
            results[ShmZcReader::strval(resp.id())] = std::move(bytes);
        }
        cv.notify_all(); });

    {
        lcz_rpc::ShmServerZc server(path, shm_prefix, 64 * 1024, 64 * 1024, 8, 1);
        server.setFlatHandler([](const fb::RpcRequest &req,
                                 lcz_rpc::FlatResponseWriter &resp)
                              {
            if (req.params())
                resp.set_result(std::span<const uint8_t>(req.params()->data(),
                                                         req.params()->size()));
            resp.send(); });
        std::thread server_thread([&]
                                  { server.start(); });

        ASSERT_TRUE(connect_with_retry(*client));
        const std::vector<uint8_t> payload = {1, 2, 3, 4};
        ASSERT_TRUE(client->send_flat("alive-1", "echo", "", "", payload));
        {
            std::unique_lock<std::mutex> lk(mtx);
            ASSERT_TRUE(cv.wait_until(
                lk, std::chrono::system_clock::now() + std::chrono::seconds(5),
                [&]
                { return results.count("alive-1") > 0; }));
            EXPECT_EQ(results.at("alive-1"), payload);
        }

        server.stop();
        server_thread.join();
    } // ~ShmServerZc 撤 ready、销毁段：客户端应在一个轮询周期内发现对端消失

    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
    while (client->connected() && std::chrono::steady_clock::now() < deadline)
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    ASSERT_FALSE(client->connected()) << "client did not notice server shutdown within 3s";

    const std::vector<uint8_t> payload = {9};
    EXPECT_FALSE(client->send_flat("after-death", "echo", "", "", payload));
    ASSERT_NE(client->connection(), nullptr);
    EXPECT_EQ(client->connection()->lastSendError(), RpcError::CONN_CLOSED);

    client->shutdown();
    unlink(path.c_str());
}
