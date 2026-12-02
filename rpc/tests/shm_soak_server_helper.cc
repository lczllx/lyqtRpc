// shm_soak_server_helper.cc — 长跑 / 连接翻台用例的常驻 SHM 服务端（测试专用）
//
// 由 test_shm_soak.cc 的 churn / restart 用例 fork+exec 启动；测试进程按轮
// SIGKILL 它来模拟服务端异常退出。Flat handler 只做一件事：把请求 params
// 原样回显成响应 result。正常运行时进程阻塞在 start() 的 accept 循环里，被
// 杀死即可，不需要优雅退出。
//
// 用法：lcz_shm_soak_server_helper <notify_path> <shm_prefix> \
//                                   <req_size> <resp_size> <max_clients>
// 退出码：2 参数错误 / 1 start() 意外返回（正常情况下只会被 SIGKILL）

#include <csignal>
#include <cstdint>
#include <cstdlib>
#include <span>

#include <unistd.h>

#include "src/server/shm_server_zc.hpp"

namespace fb = lcz_rpc::fb;

int main(int argc, char **argv)
{
    if (argc != 6)
        return 2;

    const size_t req_size = std::strtoul(argv[3], nullptr, 10);
    const size_t resp_size = std::strtoul(argv[4], nullptr, 10);
    const int max_clients = std::atoi(argv[5]);
    if (req_size == 0 || resp_size == 0 || max_clients <= 0)
        return 2;

    // 握手/响应写在对端已关闭时可能触发 SIGPIPE，helper 不应因此提前退出
    signal(SIGPIPE, SIG_IGN);

    lcz_rpc::ShmServerZc server(argv[1], argv[2], req_size, resp_size, max_clients, 1);
    server.setFlatHandler([](const fb::RpcRequest &req, lcz_rpc::FlatResponseWriter &resp)
                          {
        if (req.params() && req.params()->size() > 0)
        {
            resp.set_result(std::span<const uint8_t>(req.params()->data(),
                                                     req.params()->size()));
        }
        resp.send(); });
    server.start();
    return 1;
}
