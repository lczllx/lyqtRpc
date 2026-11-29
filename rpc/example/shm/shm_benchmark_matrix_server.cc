// ==================================================================
// shm_benchmark_matrix_server.cc — P2 性能矩阵服务端
//
// 用法: shm_benchmark_matrix_server <path> <ring_bytes> <workers>
//   path = json | proto | flat
//   ring_bytes 同时作为 req / resp 环容量（矩阵里的 ring 尺寸扫描项）
// Flat 的 G3-before 列由脚本以 LCZ_SHM_DISABLE_DIRECT_WRITE=1 启动本进程得到。
// ==================================================================
#include "bench_alloc_counter.h"
#include "log_system/lcz_log.h" // dlmuduo 自带的日志库（与 lcz 是两套）
#include "src/general/message.hpp"
#include "src/general/log_system/lcz_log.h"
#include "src/general/shm_channel.hpp"
#include "src/server/shm_server.hpp"
#include "src/server/shm_server_proto.hpp"
#include "src/server/shm_server_zc.hpp"

#include <signal.h>
#include <sys/resource.h>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <span>
#include <string>
#include <thread>

namespace
{
    std::atomic<bool> running{true};

    constexpr const char *kNotifyJson = "lcz_shm_matrix_json_notify";
    constexpr const char *kNotifyProto = "lcz_shm_matrix_proto_notify";
    constexpr const char *kNotifyFlat = "lcz_shm_matrix_flat_notify";
    constexpr const char *kPrefixJson = "lcz_shm_matrix_json";
    constexpr const char *kPrefixProto = "lcz_shm_matrix_proto";
    constexpr const char *kPrefixFlat = "lcz_shm_matrix_flat";
    constexpr int kMaxClients = 64;

    struct CpuMs
    {
        long user = 0;
        long sys = 0;
    };

    CpuMs cpu_now()
    {
        struct rusage ru;
        getrusage(RUSAGE_SELF, &ru);
        return {ru.ru_utime.tv_sec * 1000L + ru.ru_utime.tv_usec / 1000L,
                ru.ru_stime.tv_sec * 1000L + ru.ru_stime.tv_usec / 1000L};
    }

    // ready 行打印时记基线；退出时的 stats 行只输出测量窗口内的增量，
    // 避免把进程启动、监听 socket、建 SHM 段的开销算进每请求统计。
    long g_ready_user_ms = 0;
    long g_ready_sys_ms = 0;
    uint64_t g_ready_alloc = 0;

    std::string ready_fields()
    {
        auto c = cpu_now();
        g_ready_user_ms = c.user;
        g_ready_sys_ms = c.sys;
        g_ready_alloc = lcz_bench::alloc_count();
        return " alloc=" + std::to_string(g_ready_alloc) +
               " user_ms=" + std::to_string(g_ready_user_ms) +
               " sys_ms=" + std::to_string(g_ready_sys_ms);
    }

    void print_stats()
    {
        auto c = cpu_now();
        auto &p = lcz_rpc::shm_profile();
        std::cout << "[matrix_server] stats"
                  << " user_ms=" << (c.user - g_ready_user_ms)
                  << " sys_ms=" << (c.sys - g_ready_sys_ms)
                  << " alloc=" << (lcz_bench::alloc_count() - g_ready_alloc)
                  << " wr_frames=" << p.write_copy_frames.load(std::memory_order_relaxed)
                  << " wr_bytes=" << p.write_copy_bytes.load(std::memory_order_relaxed)
                  << " rd_frames=" << p.read_copy_frames.load(std::memory_order_relaxed)
                  << " rd_bytes=" << p.read_copy_bytes.load(std::memory_order_relaxed)
                  << " pad_frames=" << p.pad_frames.load(std::memory_order_relaxed)
                  << " pad_bytes=" << p.pad_bytes.load(std::memory_order_relaxed)
                  << " tail_skips=" << p.tail_skips.load(std::memory_order_relaxed)
                  << " heap_frames=" << p.heap_flat_frames.load(std::memory_order_relaxed)
                  << " heap_bytes=" << p.heap_flat_bytes.load(std::memory_order_relaxed)
                  << " fallbacks=" << p.fallbacks.load(std::memory_order_relaxed)
                  << " notify_errors=" << p.notify_errors.load(std::memory_order_relaxed)
                  << std::endl;
    }
}

int main(int argc, char *argv[])
{
    const std::string path = argc > 1 ? argv[1] : "flat";
    const size_t ring = argc > 2 ? std::strtoull(argv[2], nullptr, 10) : 8 * 1024 * 1024;
    const int workers = argc > 3 ? std::atoi(argv[3]) : 4;

    signal(SIGINT, [](int)
           { running = false; });
    signal(SIGTERM, [](int)
           { running = false; });
    lcz::LoggerManager::getInstance().rootLogger()->setLevel(lcz::LogLevel::value::ERROR);
    // dlmuduo 的 root logger 与 lcz 是两套，默认 DEBUG。proto 路径的
    // LoopThread 每次 Poll 都会打一行调试日志（且不带换行），一次 3 秒案例
    // 能写出约 20MB，日志格式化与写盘的分配/CPU 会混进服务端统计。
    dlmuduo::LoggerManager::getInstance().rootLogger()->setLevel(dlmuduo::LogLevel::value::ERROR);

    std::string notify_path;
    if (path == "json")
    {
        lcz_rpc::ShmServer server(kNotifyJson, kPrefixJson, ring, ring, kMaxClients, workers);
        server.setMessageCallback([](const lcz_rpc::BaseConnection::ptr &conn,
                                     lcz_rpc::BaseMessage::ptr &msg)
                                  {
            auto req = std::dynamic_pointer_cast<lcz_rpc::RpcRequest>(msg);
            if (!req) return;
            auto resp = lcz_rpc::MessageFactory::create<lcz_rpc::RpcResponse>();
            resp->setId(req->rid());
            resp->setMsgType(lcz_rpc::MsgType::RSP_RPC);
            if (req->method() == "echo") {
                resp->setRcode(lcz_rpc::RespCode::SUCCESS);
                resp->setResult(req->params()["data"]);
            } else {
                resp->setRcode(lcz_rpc::RespCode::SERVICE_NOT_FOUND);
                resp->setResult(Json::Value());
            }
            conn->send(resp); });
        notify_path = kNotifyJson;
        std::jthread srv([&]
                         { server.start(); });
        std::cout << "[matrix_server] json ready ring=" << ring << " workers=" << workers
                  << ready_fields() << std::endl;
        while (running)
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        server.stop();
        srv.join();
    }
    else if (path == "proto")
    {
        lcz_rpc::ShmServerProto server(kNotifyProto, kPrefixProto, ring, ring, kMaxClients, workers);
        server.setMessageCallback([](const lcz_rpc::BaseConnection::ptr &conn,
                                     lcz_rpc::BaseMessage::ptr &msg)
                                  {
            auto req = std::dynamic_pointer_cast<lcz_rpc::ProtoRpcRequest>(msg);
            if (!req) return;
            auto resp = lcz_rpc::MessageFactory::create<lcz_rpc::ProtoRpcResponse>();
            resp->setId(req->rid());
            resp->setMsgType(lcz_rpc::MsgType::RSP_RPC_PROTO);
            if (req->method() == "echo") {
                resp->setRcode(lcz_rpc::RespCode::SUCCESS);
                resp->setBody(req->body());
            } else {
                resp->setRcode(lcz_rpc::RespCode::SERVICE_NOT_FOUND);
            }
            conn->send(resp); });
        notify_path = kNotifyProto;
        std::jthread srv([&]
                         { server.start(); });
        std::cout << "[matrix_server] proto ready ring=" << ring << " workers=" << workers
                  << ready_fields() << std::endl;
        while (running)
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        server.stop();
        srv.join();
    }
    else if (path == "flat" || path == "flat-heap")
    {
        // flat-heap 列：服务端由脚本带 LCZ_SHM_DISABLE_DIRECT_WRITE=1 启动，
        // ShmServerZc 构造时读该环境变量决定 direct_write，这里无需区分。
        lcz_rpc::ShmServerZc server(kNotifyFlat, kPrefixFlat, ring, ring, kMaxClients, workers);
        server.setFlatHandler([](const lcz_rpc::fb::RpcRequest &req,
                                 lcz_rpc::FlatResponseWriter &resp)
                              {
            resp.set_id(lcz_rpc::ShmZcReader::strview(req.id()));
            if (lcz_rpc::ShmZcReader::strview(req.method()) != "echo") {
                resp.set_rcode(static_cast<int>(lcz_rpc::RespCode::SERVICE_NOT_FOUND));
                resp.set_result({});
            } else {
                auto *params = req.params();
                resp.set_rcode(static_cast<int>(lcz_rpc::RespCode::SUCCESS));
                resp.set_result(params
                                    ? std::span<const uint8_t>(params->data(), params->size())
                                    : std::span<const uint8_t>{});
            }
            resp.send(); });
        notify_path = kNotifyFlat;
        std::jthread srv([&]
                         { server.start(); });
        const bool direct = !lcz_rpc::flat_direct_write_disabled();
        std::cout << "[matrix_server] flat ready ring=" << ring << " workers=" << workers
                  << " direct_write=" << (direct ? 1 : 0) << ready_fields() << std::endl;
        while (running)
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        server.stop();
        srv.join();
    }
    else
    {
        std::cerr << "unknown path: " << path << std::endl;
        return 2;
    }

    print_stats();
    std::cout << "[matrix_server] " << path << " exit" << std::endl;
    return 0;
}
