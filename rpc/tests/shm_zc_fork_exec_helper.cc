// shm_zc_fork_exec_helper.cc — fork + exec 用例的辅助进程（测试专用）
//
// 由 test_shm_zero_copy_path.cc 的 ForkExecIndependentProcess 用例 exec 启动。
// exec 会丢掉父进程继承来的 mmap，helper 必须自己 open 段，因此它验证的是
// “两个真正独立的地址空间通过同一块共享内存按 FlatBuffers 帧往返”，比 fork
// （子进程仍带着父进程映射，只是不复用对象）更接近独立进程的字面要求。
//
// 用法：lcz_shm_zc_fork_exec_helper <shm_name>
// 流程：open 段 → 等一个 REQ_RPC_FLAT 请求视图 → verifier 校验 → 把 id 和
//       params 回显进一个 RSP_RPC_FLAT 响应 → 退出。
// 退出码（父进程据此断言失败阶段）：
//   0 成功 / 1 参数缺失 / 2 open 失败 / 3 帧类型不对 / 4 verifier 拒绝
//   5 响应写失败 / 6 等请求超时

#include <chrono>
#include <cstdint>
#include <span>
#include <string>
#include <thread>

#include "flatbuffers/flatbuffers.h"
#include "rpc_message_generated.h"
#include "src/general/shm_channel.hpp"
#include "src/general/shm_zc_adaptor.hpp"

namespace fb = lcz_rpc::fb;

int main(int argc, char **argv)
{
    if (argc < 2)
        return 1;

    lcz_rpc::ShmChannel channel;
    if (!channel.open(argv[1]))
        return 2;

    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    for (;;)
    {
        auto lease = channel.try_read_request_view();
        if (lease)
        {
            if (lease->type() != lcz_rpc::MsgType::REQ_RPC_FLAT)
                return 3;

            lcz_rpc::ShmZcReader reader(lease->body());
            const auto *req = reader.as<fb::RpcRequest>();
            if (!req)
                return 4;

            // 视图只在 lease 释放前有效：先把要回显的内容拷进堆 builder，
            // 再 release，最后才发布响应。
            flatbuffers::FlatBufferBuilder builder(256);
            auto id = lcz_rpc::flat_create_string(builder, lcz_rpc::ShmZcReader::strview(req->id()));
            auto result =
                req->params()
                    ? lcz_rpc::flat_create_bytes(
                          builder, std::span<const uint8_t>(req->params()->data(),
                                                           req->params()->size()))
                    : lcz_rpc::flat_create_bytes(builder, {});
            builder.Finish(fb::CreateRpcResponse(builder, id, 0, result));
            std::string body(reinterpret_cast<const char *>(builder.GetBufferPointer()),
                             builder.GetSize());
            lease->release();

            if (!channel.write_response(body, lcz_rpc::MsgType::RSP_RPC_FLAT, 500))
                return 5;
            return 0;
        }

        if (std::chrono::steady_clock::now() >= deadline)
            return 6;
        std::this_thread::yield();
    }
}
