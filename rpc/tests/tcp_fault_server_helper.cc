// tcp_fault_server_helper.cc — TCP 集成测试（ServerProcessKilledDuringCall）的辅助进程
// -----------------------------------------------------------------------------
// 用法：tcp_fault_server_helper <port> <write_fd>
//   1. 在 <port> 上起真实 RpcServer，注册 proto 方法 tcp.slow_echo：
//      handler 先向 <write_fd> 写 'G'，再 sleep 5s，然后回显 data。
//   2. listen 就绪后向 <write_fd> 写 'R'，供父进程确认可以发起请求。
//   3. join 服务线程：父进程在 handler sleep 期间 SIGKILL 本进程，
//      join 永远不会返回——这正是用例要模拟的「服务端进程消失」。
// 退出码：2 参数错误，3 监听超时，4 写就绪字节失败。
// 说明：stdout/stderr 由父进程重定向到 /dev/null，本文件不做日志初始化。

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <chrono>
#include <cstdlib>
#include <memory>
#include <thread>

#include "src/general/message.hpp"
#include "src/server/rpc_server.hpp"

int main(int argc, char **argv)
{
    if (argc < 3)
        return 2;
    const int port = std::atoi(argv[1]);
    const int wfd = std::atoi(argv[2]);
    if (port <= 0 || port > 65535 || wfd < 0)
        return 2;

    auto server = std::make_shared<lcz_rpc::server::RpcServer>(
        lcz_rpc::HostInfo("127.0.0.1", port), false);
    server->registerProtoHandler<lcz_rpc::proto::EchoRequest, lcz_rpc::proto::EchoResponse>(
        "tcp.slow_echo",
        [wfd](const lcz_rpc::BaseConnection::ptr &, const lcz_rpc::proto::EchoRequest &req,
              lcz_rpc::proto::EchoResponse *resp)
        {
            const char in_handler = 'G';
            (void)!::write(wfd, &in_handler, 1);
            std::this_thread::sleep_for(std::chrono::seconds(5));
            resp->set_data(req.data());
        });

    std::thread server_thread([server]()
                              { server->start(); });

    // 连接自己能成功即证明 start() 已执行到 Listen()（bind 之后未 listen 时会被拒）
    bool listening = false;
    for (int i = 0; i < 500 && !listening; ++i)
    {
        int fd = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
        if (fd >= 0)
        {
            sockaddr_in addr{};
            addr.sin_family = AF_INET;
            addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
            addr.sin_port = htons(static_cast<uint16_t>(port));
            if (::connect(fd, reinterpret_cast<sockaddr *>(&addr), sizeof(addr)) == 0)
                listening = true;
            ::close(fd);
        }
        if (!listening)
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    if (!listening)
        return 3;
    const char ready = 'R';
    if (::write(wfd, &ready, 1) != 1)
        return 4;

    // 阻塞到被 SIGKILL；正常返回只可能发生在父进程没杀我们（用例失败）时
    server_thread.join();
    return 0;
}
