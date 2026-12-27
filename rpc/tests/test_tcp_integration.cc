// test_tcp_integration.cc — 真实 TCP 链路集成测试（7 个用例）
// -----------------------------------------------------------------------------
// 测什么：起真实 RpcServer / MuduoClient、跑 dlmuduo 事件循环、经过 LV 定帧与
// RpcServer/RpcClient 的收包与连接生命周期，覆盖模块级测试测不到的网络行为：
//   1. FramingSplitAndStickyFrames      粘包、长度字段跨包、body 差 1 字节的半包
//   2. OutOfOrderResponsesMatchRequestId 乱序响应的 rid 匹配与 payload 不串号
//   3. TimeoutAndLateResponseRace       超时、迟到响应、超时与响应两侧竞争
//   4. ServerProcessKilledDuringCall    服务端进程被 SIGKILL，在途请求有界失败
//   5. LargeFrameAndInvalidFrames       1MB 大帧、非法 MsgType、超 10MB 不完整帧
//   6. DirectClientDoesNotReconnect     服务端断连、不自动重连、手动重连、重启后仍不重连
//   7. SharedClientConcurrentSendAndClose 共享 client 并发发送 + 关闭期间仍在发送
// 不测：负数 total_len 的帧——LVProtocol::canProcessed 对负数永远返回 false
//       （net.hpp:97-102），语义是永久等待，不适合作为 CI 用例；
//       ≥10MB 的完整帧——超 10MB 的不完整帧（第 5 个用例）必然先触发上限关闭；
//       注册中心 / 网关的真实 TCP——它们不在本次范围。
// 说明：服务端 Dispacher 在 handler 执行期间持锁（dispacher.hpp:70），同一服务端的
//       RPC 处理是串行的；用例不假设两个请求能在服务端并行执行。
// 所有等待用 system_clock + poll 截止（TSan 下 steady_clock 条件变量会误报）。
// TCP 用例自带端口与后台线程，不要用 `ctest -j` 并行跑它们。

#include <gtest/gtest.h>

#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <poll.h>
#include <signal.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <future>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include <jsoncpp/json/json.h>

#include "src/client/caller.hpp"
#include "src/client/requestor.hpp"
#include "src/client/rpc_client.hpp"
#include "src/general/message.hpp"
#include "src/general/metrics.hpp"
#include "src/general/net.hpp"
#include "src/server/rpc_server.hpp"
#include "string_buffer.hpp"

using lcz_rpc::BaseClient;
using lcz_rpc::BaseConnection;
using lcz_rpc::BaseMessage;
using lcz_rpc::ClientFactory;
using lcz_rpc::HostInfo;
using lcz_rpc::MessageFactory;
using lcz_rpc::MsgType;
using lcz_rpc::ProtocolFactory;
using lcz_rpc::RespCode;
using lcz_rpc::RpcError;
using lcz_rpc::RpcRequest;
using lcz_rpc::RpcResponse;
using lcz_rpc::client::Requestor;
using lcz_rpc::client::RpcCaller;
using lcz_rpc::client::RpcClient;
using lcz_rpc::server::RpcServer;
using lcz_rpc::server::ServiceDescribe;
using lcz_rpc::server::ValType;

using clk = std::chrono::system_clock;

namespace
{
    // ===================== 时间/等待工具 =====================

    std::chrono::milliseconds ms(long long v)
    {
        return std::chrono::milliseconds(v);
    }

    // 距 deadline 还剩多少毫秒（已过期返回 0）
    int msUntil(clk::time_point deadline)
    {
        auto left = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - clk::now());
        return left.count() > 0 ? static_cast<int>(left.count()) : 0;
    }

    // 轮询等待条件成立；deadline 以 system_clock 计
    template <typename Pred>
    bool waitUntil(Pred pred, std::chrono::milliseconds timeout)
    {
        auto deadline = clk::now() + timeout;
        while (!pred())
        {
            if (clk::now() >= deadline)
                return pred();
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        return true;
    }

    // ===================== 端口与连接工具 =====================

    // 让内核分配一个空闲端口：bind 0.0.0.0:0 后读回端口再关闭。
    // 不设 SO_REUSEPORT，与 dlmuduo 监听套接字（REUSEADDR+REUSEPORT）的语义错开。
    uint16_t pickFreePort()
    {
        int fd = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
        if (fd < 0)
            return 0;
        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_addr.s_addr = htonl(INADDR_ANY);
        addr.sin_port = 0;
        uint16_t port = 0;
        if (::bind(fd, reinterpret_cast<sockaddr *>(&addr), sizeof(addr)) == 0)
        {
            socklen_t len = sizeof(addr);
            if (::getsockname(fd, reinterpret_cast<sockaddr *>(&addr), &len) == 0)
                port = ntohs(addr.sin_port);
        }
        ::close(fd);
        return port;
    }

    // 端口现在能否被重新 bind（用来确认旧 listener 已消失）。
    // 带 SO_REUSEADDR：允许覆盖 TIME_WAIT 连接但并不允许抢一个仍在 LISTEN 的端口
    // （dlmuduo 监听套接字带 SO_REUSEPORT，只有双方都带 REUSEPORT 才能共享端口）。
    bool canBind(uint16_t port)
    {
        int fd = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
        if (fd < 0)
            return false;
        int one = 1;
        ::setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_addr.s_addr = htonl(INADDR_ANY);
        addr.sin_port = htons(port);
        bool ok = ::bind(fd, reinterpret_cast<sockaddr *>(&addr), sizeof(addr)) == 0;
        ::close(fd);
        return ok;
    }

    // 非阻塞 connect，带 poll 截止；成功返回 fd（非阻塞），失败返回 -1
    int connectRaw(uint16_t port, int timeout_ms)
    {
        int fd = ::socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
        if (fd < 0)
            return -1;
        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        addr.sin_port = htons(port);
        if (::connect(fd, reinterpret_cast<sockaddr *>(&addr), sizeof(addr)) != 0)
        {
            if (errno != EINPROGRESS)
            {
                ::close(fd);
                return -1;
            }
            pollfd p{fd, POLLOUT, 0};
            int r;
            do
            {
                r = ::poll(&p, 1, timeout_ms);
            } while (r < 0 && errno == EINTR);
            if (r <= 0)
            {
                ::close(fd);
                return -1;
            }
            int err = 0;
            socklen_t len = sizeof(err);
            if (::getsockopt(fd, SOL_SOCKET, SO_ERROR, &err, &len) < 0 || err != 0)
            {
                ::close(fd);
                return -1;
            }
        }
        return fd;
    }

    // 循环 connect 直到成功：RpcServer 构造时只 bind，start() 才 Listen，
    // 这个窗口内连接会被拒绝
    bool waitListening(uint16_t port, std::chrono::milliseconds timeout)
    {
        auto deadline = clk::now() + timeout;
        while (true)
        {
            int fd = connectRaw(port, 200);
            if (fd >= 0)
            {
                ::close(fd);
                return true;
            }
            if (clk::now() >= deadline)
                return false;
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
    }

    // 一个裸 TCP 连接的 RAII 包装：非阻塞 fd + poll 截止语义
    class RawConn
    {
    public:
        RawConn() = default;
        explicit RawConn(int fd) : _fd(fd) {}
        ~RawConn() { close(); }
        RawConn(const RawConn &) = delete;
        RawConn &operator=(const RawConn &) = delete;

        bool valid() const { return _fd >= 0; }
        int fd() const { return _fd; }
        void close()
        {
            if (_fd >= 0)
            {
                ::close(_fd);
                _fd = -1;
            }
        }

        // 完整发出 data；遇到 EAGAIN 时 poll(POLLOUT) 直到 deadline
        bool sendAll(const std::string &data, std::chrono::milliseconds timeout)
        {
            auto deadline = clk::now() + timeout;
            size_t sent = 0;
            while (sent < data.size())
            {
                ssize_t n = ::send(_fd, data.data() + sent, data.size() - sent, MSG_NOSIGNAL);
                if (n > 0)
                {
                    sent += static_cast<size_t>(n);
                    continue;
                }
                if (n < 0 && errno == EINTR)
                    continue;
                if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK))
                {
                    pollfd p{_fd, POLLOUT, 0};
                    int r;
                    do
                    {
                        r = ::poll(&p, 1, msUntil(deadline));
                    } while (r < 0 && errno == EINTR);
                    if (r <= 0)
                        return false;
                    continue;
                }
                return false;
            }
            return true;
        }

        // timeout 内是否可读（EOF/错误也算可读，便于后续 recv 得到 0/错误）
        bool pollIn(int timeout_ms)
        {
            if (_fd < 0)
                return false;
            pollfd p{_fd, POLLIN, 0};
            int r;
            do
            {
                r = ::poll(&p, 1, timeout_ms);
            } while (r < 0 && errno == EINTR);
            return r > 0 && (p.revents & (POLLIN | POLLHUP | POLLERR)) != 0;
        }

        bool recvExact(size_t n, std::string &out, clk::time_point deadline)
        {
            out.clear();
            out.reserve(n);
            while (out.size() < n)
            {
                int left = msUntil(deadline);
                if (left <= 0 && !pollIn(0))
                    return false;
                if (!pollIn(left))
                    return false;
                char buf[65536];
                size_t want = std::min(sizeof(buf), n - out.size());
                ssize_t r = ::recv(_fd, buf, want, 0);
                if (r > 0)
                {
                    out.append(buf, static_cast<size_t>(r));
                    continue;
                }
                if (r == 0)
                    return false; // EOF
                if (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK)
                    continue;
                return false;
            }
            return true;
        }

        // 读一帧 LV 协议（4B total_len + total_len 字节）
        bool readFrame(std::string &frame, std::chrono::milliseconds timeout)
        {
            auto deadline = clk::now() + timeout;
            std::string header;
            if (!recvExact(4, header, deadline))
                return false;
            uint32_t be = 0;
            std::memcpy(&be, header.data(), 4);
            int32_t len = static_cast<int32_t>(ntohl(be));
            if (len < 0)
                return false;
            std::string body;
            if (!recvExact(static_cast<size_t>(len), body, deadline))
                return false;
            frame = header + body;
            return true;
        }

        // 等到对端关闭（recv 返回 0 或 ECONNRESET）；只要还有数据就继续丢弃
        bool waitEof(std::chrono::milliseconds timeout)
        {
            auto deadline = clk::now() + timeout;
            while (true)
            {
                int left = msUntil(deadline);
                if (left <= 0 && !pollIn(0))
                    return false;
                if (!pollIn(left))
                    return false;
                char buf[4096];
                ssize_t r = ::recv(_fd, buf, sizeof(buf), 0);
                if (r == 0)
                    return true;
                if (r < 0)
                {
                    if (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK)
                        continue;
                    return errno == ECONNRESET;
                }
                // 还有数据：继续读直到 EOF
            }
        }

    private:
        int _fd = -1;
    };

    // ===================== 消息构造/解析 =====================

    // 用默认 ProtobufSerializer 的 LV 协议把消息编成线缆字节
    std::string buildFrame(const BaseMessage::ptr &msg)
    {
        auto proto = ProtocolFactory::create();
        return proto->serialize(msg);
    }

    // 解析一帧 LV 字节串；失败返回 nullptr
    BaseMessage::ptr parseFrame(const std::string &frame)
    {
        auto proto = ProtocolFactory::create();
        auto buf = std::make_shared<lcz_rpc::test::StringBuffer>(frame);
        BaseMessage::ptr msg;
        if (!proto->onMessage(buf, msg))
            return nullptr;
        return msg;
    }

    Json::Value makeEchoParams(const std::string &a, int b)
    {
        Json::Value p(Json::objectValue);
        p["a"] = a;
        p["b"] = b;
        return p;
    }

    // method=tcp.echo，params {a:string, b:int}
    RpcRequest::ptr makeEchoRequest(const std::string &rid, const std::string &a, int b)
    {
        auto req = MessageFactory::create<RpcRequest>();
        req->setId(rid);
        req->setMsgType(MsgType::REQ_RPC);
        req->setMethod("tcp.echo");
        req->setParams(makeEchoParams(a, b));
        req->setTraceId(rid);
        req->setSpanId("span-" + rid);
        return req;
    }

    // 服务端 JSON 回显：result = params["a"] + to_string(params["b"])
    void registerJsonEcho(RpcServer &srv, const std::string &method)
    {
        auto cb = [](const Json::Value &params, Json::Value &result)
        {
            result = params["a"].asString() + std::to_string(params["b"].asInt());
        };
        std::vector<ServiceDescribe::ParamsDescribe> desc = {
            {"a", ValType::STRING},
            {"b", ValType::INTEGRAL},
        };
        srv.registerMethod(std::make_shared<ServiceDescribe>(
            std::string(method), std::move(cb), std::move(desc), ValType::STRING));
    }

    // ===================== 环境变量 RAII =====================

    // 重试/熔断配置在对象构造时读一次，测试里必须在构造前设置、析构后恢复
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

    // ===================== 连接数指标（只用于等待静默，不断言取值） =====================

    double connectionGauge()
    {
        return lcz_rpc::metrics::Registry::instance()
            .gauge("rpc_connection_count", "Active connections", {})
            .value();
    }

    bool waitGaugeAtMost(double base, std::chrono::milliseconds timeout)
    {
        return waitUntil([base]()
                         { return connectionGauge() <= base; },
                         timeout);
    }

    // ===================== 真实 RpcServer 的 RAII 托管 =====================

    // RpcServer 必须在「服务线程」里构造+start：startInThread() 存在 EventLoop
    // 线程亲和性隐患（构造与 Start 不在同一线程）。这里把构造、注册、start 全
    // 放进同一个线程，主线程只通过 ready 标志确认。
    // 析构前先等连接数回到基线：TcpServer 的成员顺序决定 _connections 先于
    // _pool 析构，带着活连接拆服务会让 worker 线程访问正在销毁的 Connection。
    class RealServer
    {
    public:
        using Setup = std::function<void(RpcServer &)>;

        RealServer(uint16_t port, Setup setup)
            : _port(port), _baseline(connectionGauge())
        {
            std::unique_lock<std::mutex> lock(_mutex);
            _thread = std::thread([this, setup = std::move(setup)]()
                                  {
                auto srv = std::make_shared<RpcServer>(HostInfo("127.0.0.1", _port), false);
                if (setup) setup(*srv);
                {
                    std::unique_lock<std::mutex> lk(_mutex);
                    _server = srv;
                }
                _cv.notify_all();
                srv->start(); });
            _cv.wait_until(lock, clk::now() + std::chrono::seconds(5),
                           [this]
                           { return _server != nullptr; });
            lock.unlock();
            if (_server)
                _ok = waitListening(_port, ms(3000));
        }
        ~RealServer() { stopAndDestroy(); }
        RealServer(const RealServer &) = delete;
        RealServer &operator=(const RealServer &) = delete;

        bool ok() const { return _server != nullptr && _ok; }

        // 真正拆掉服务：等连接静默 → 停 base loop → join 服务线程 → 析构 TcpServer
        // （只 stop() 不够：监听 fd 与 worker 连接都还活着）
        void stopAndDestroy()
        {
            if (!_server)
                return;
            waitGaugeAtMost(_baseline, ms(2000));
            _server->stop();
            if (_thread.joinable())
                _thread.join();
            _server.reset();
        }

    private:
        uint16_t _port;
        double _baseline;
        bool _ok = false;
        std::mutex _mutex;
        std::condition_variable _cv;
        std::shared_ptr<RpcServer> _server;
        std::thread _thread;
    };

    // ===================== 真实 client 栈（MuduoClient + Requestor + RpcCaller） =====================

    class ClientStack
    {
    public:
        explicit ClientStack(uint16_t port) : _port(port)
        {
            _requestor = std::make_shared<Requestor>();
            _client = ClientFactory::create("127.0.0.1", static_cast<int>(port));
            auto r = _requestor;
            _client->setMessageCallback([r](const BaseConnection::ptr &conn, BaseMessage::ptr &msg)
                                        {
                const MsgType t = msg->msgType();
                if (t == MsgType::RSP_RPC || t == MsgType::RSP_RPC_PROTO)
                    r->onResponse(conn, msg); });
            _caller = std::make_shared<RpcCaller>(_requestor, nullptr);
        }

        // probe=true 时先等对方 listen（真实 RpcServer 需要）；
        // 对自定义的假服务端不能探测：探测连接会抢走它唯一一次 accept
        bool connect(bool probe = true)
        {
            if (probe && !waitListening(_port, ms(3000)))
                return false;
            _client->connect(); // 阻塞到连接建立
            return _client->connected();
        }

        void shutdown() { _client->shutdown(); }

        const BaseClient::ptr &client() const { return _client; }
        const Requestor::ptr &requestor() const { return _requestor; }
        const RpcCaller::ptr &caller() const { return _caller; }

    private:
        uint16_t _port;
        // 声明顺序即析构逆序：client 先停，回调对象（caller/requestor）后销毁
        Requestor::ptr _requestor;
        BaseClient::ptr _client;
        RpcCaller::ptr _caller;
    };

    // ===================== 倒序响应的假服务端（T2 用） =====================

    // 只接受一条连接、读满 frame_count 帧请求，然后按倒序回响应、关闭。
    // 响应 id = 请求 id，result = 请求 params，客户端据此校验 rid 与 payload 的匹配。
    class FakeReverseServer
    {
    public:
        explicit FakeReverseServer(size_t frame_count) : _frame_count(frame_count)
        {
            _listen_fd = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
            if (_listen_fd < 0)
            {
                fail("socket");
                return;
            }
            int one = 1;
            ::setsockopt(_listen_fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
            sockaddr_in addr{};
            addr.sin_family = AF_INET;
            addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
            addr.sin_port = 0;
            if (::bind(_listen_fd, reinterpret_cast<sockaddr *>(&addr), sizeof(addr)) != 0)
            {
                fail("bind");
                return;
            }
            if (::listen(_listen_fd, 8) != 0)
            {
                fail("listen");
                return;
            }
            socklen_t len = sizeof(addr);
            if (::getsockname(_listen_fd, reinterpret_cast<sockaddr *>(&addr), &len) != 0)
            {
                fail("getsockname");
                return;
            }
            _port = ntohs(addr.sin_port);
            _thread = std::thread([this]()
                                  { run(); });
        }
        ~FakeReverseServer()
        {
            if (_thread.joinable())
                _thread.join();
            if (_listen_fd >= 0)
                ::close(_listen_fd);
        }
        FakeReverseServer(const FakeReverseServer &) = delete;
        FakeReverseServer &operator=(const FakeReverseServer &) = delete;

        uint16_t port() const { return _port; }

        bool waitDone(std::chrono::milliseconds timeout)
        {
            std::unique_lock<std::mutex> lock(_mutex);
            return _cv.wait_until(lock, clk::now() + timeout, [this]
                                  { return _done; });
        }

        std::string error() const
        {
            std::lock_guard<std::mutex> lock(_mutex);
            return _error;
        }

    private:
        void fail(const std::string &e)
        {
            {
                std::lock_guard<std::mutex> lock(_mutex);
                if (_error.empty())
                    _error = e;
                _done = true;
            }
            _cv.notify_all();
        }

        int acceptWithDeadline(int timeout_ms)
        {
            pollfd p{_listen_fd, POLLIN, 0};
            int r;
            do
            {
                r = ::poll(&p, 1, timeout_ms);
            } while (r < 0 && errno == EINTR);
            if (r <= 0)
                return -1;
            sockaddr_in peer{};
            socklen_t len = sizeof(peer);
            return ::accept(_listen_fd, reinterpret_cast<sockaddr *>(&peer), &len);
        }

        // 从累积字节里切出完整帧并解析，返回消费掉的字节数
        size_t drainFrames(std::string &acc, std::vector<BaseMessage::ptr> &reqs)
        {
            size_t consumed = 0;
            while (acc.size() - consumed >= 4)
            {
                uint32_t be = 0;
                std::memcpy(&be, acc.data() + consumed, 4);
                int32_t len = static_cast<int32_t>(ntohl(be));
                if (len < 0)
                    return consumed;
                const size_t total = 4 + static_cast<size_t>(len);
                if (acc.size() - consumed < total)
                    break;
                auto msg = parseFrame(acc.substr(consumed, total));
                if (!msg)
                {
                    fail("parse request failed");
                    return consumed;
                }
                consumed += total;
                reqs.push_back(msg);
                if (reqs.size() >= _frame_count)
                    break;
            }
            if (consumed > 0)
                acc.erase(0, consumed);
            return consumed;
        }

        void run()
        {
            int conn_fd = acceptWithDeadline(5000);
            if (conn_fd < 0)
            {
                fail("accept timeout");
                return;
            }

            std::string acc;
            std::vector<BaseMessage::ptr> reqs;
            auto deadline = clk::now() + std::chrono::seconds(10);
            while (reqs.size() < _frame_count)
            {
                drainFrames(acc, reqs);
                if (reqs.size() >= _frame_count)
                    break;
                int left = msUntil(deadline);
                if (left <= 0)
                    break;
                pollfd p{conn_fd, POLLIN, 0};
                int r;
                do
                {
                    r = ::poll(&p, 1, left);
                } while (r < 0 && errno == EINTR);
                if (r <= 0)
                    break;
                char buf[65536];
                ssize_t n = ::recv(conn_fd, buf, sizeof(buf), 0);
                if (n <= 0)
                    break;
                acc.append(buf, static_cast<size_t>(n));
            }
            if (reqs.size() < _frame_count)
            {
                fail("timeout waiting requests");
                ::close(conn_fd);
                return;
            }

            // 倒序构造响应，一次性写回
            std::string out;
            auto proto = ProtocolFactory::create();
            for (auto it = reqs.rbegin(); it != reqs.rend(); ++it)
            {
                auto req = std::dynamic_pointer_cast<RpcRequest>(*it);
                if (!req)
                {
                    fail("non-rpc request");
                    break;
                }
                auto resp = MessageFactory::create<RpcResponse>();
                resp->setId(req->rid());
                resp->setMsgType(MsgType::RSP_RPC);
                resp->setRcode(RespCode::SUCCESS);
                resp->setResult(req->params());
                out += proto->serialize(resp);
            }
            size_t sent = 0;
            while (sent < out.size())
            {
                ssize_t n = ::send(conn_fd, out.data() + sent, out.size() - sent, MSG_NOSIGNAL);
                if (n > 0)
                {
                    sent += static_cast<size_t>(n);
                    continue;
                }
                if (n < 0 && errno == EINTR)
                    continue;
                fail("send responses failed");
                break;
            }
            ::shutdown(conn_fd, SHUT_WR);
            ::close(conn_fd);

            {
                std::lock_guard<std::mutex> lock(_mutex);
                _done = true;
            }
            _cv.notify_all();
        }

        size_t _frame_count;
        int _listen_fd = -1;
        uint16_t _port = 0;
        std::thread _thread;
        mutable std::mutex _mutex;
        std::condition_variable _cv;
        bool _done = false;
        std::string _error;
    };

    // ===================== 子进程 RAII（T4 用） =====================

    class ChildGuard
    {
    public:
        explicit ChildGuard(pid_t pid) : _pid(pid) {}
        ~ChildGuard()
        {
            if (_pid > 0)
            {
                ::kill(_pid, SIGKILL);
                int status = 0;
                ::waitpid(_pid, &status, 0);
            }
        }
        ChildGuard(const ChildGuard &) = delete;
        ChildGuard &operator=(const ChildGuard &) = delete;

        pid_t pid() const { return _pid; }

        // 杀掉并回收；返回 waitpid 的结果，status 通过出参带回
        pid_t killAndReap(int *status)
        {
            if (_pid <= 0)
                return -1;
            ::kill(_pid, SIGKILL);
            int st = 0;
            pid_t r = ::waitpid(_pid, &st, 0);
            if (r == _pid)
                _pid = -1;
            if (status)
                *status = st;
            return r;
        }

    private:
        pid_t _pid;
    };

    // 从 fd 读一个字节，超时返回 false
    bool readByteDeadline(int fd, char &out, std::chrono::milliseconds timeout)
    {
        auto deadline = clk::now() + timeout;
        while (true)
        {
            pollfd p{fd, POLLIN, 0};
            int r;
            do
            {
                r = ::poll(&p, 1, msUntil(deadline));
            } while (r < 0 && errno == EINTR);
            if (r <= 0)
                return false;
            ssize_t n = ::read(fd, &out, 1);
            if (n == 1)
                return true;
            if (n == 0)
                return false; // 子进程退出且未写字节
            if (errno == EINTR)
                continue;
            return false;
        }
    }

    // ===================== 同步 echo 调用（JSON，用于真实 server 的用例） =====================

    bool jsonEcho(const BaseConnection::ptr &conn, const RpcCaller::ptr &caller,
                  const std::string &a, int b, std::string &result,
                  std::chrono::milliseconds timeout)
    {
        Json::Value out;
        RpcError err = RpcError::OK;
        if (!caller->call(conn, "tcp.echo", makeEchoParams(a, b), out, &err, timeout))
            return false;
        result = out.asString();
        return true;
    }
} // namespace

// =============================================================================
// T1：粘包、长度字段跨包、半包
// =============================================================================

TEST(TcpIntegrationTest, FramingSplitAndStickyFrames)
{
    const uint16_t port = pickFreePort();
    ASSERT_NE(port, 0);
    RealServer server(port, [](RpcServer &srv)
                      { registerJsonEcho(srv, "tcp.echo"); });
    ASSERT_TRUE(server.ok()) << "server failed to start on port " << port;

    // ---- 粘包：两帧一次 send，服务端应回两条独立响应 ----
    {
        RawConn conn(connectRaw(port, 5000));
        ASSERT_TRUE(conn.valid());

        const std::string frame1 = buildFrame(makeEchoRequest("rid-1", "x", 1));
        const std::string frame2 = buildFrame(makeEchoRequest("rid-2", "y", 2));
        ASSERT_TRUE(conn.sendAll(frame1 + frame2, ms(5000)));

        std::map<std::string, std::string> got;
        for (int i = 0; i < 2; ++i)
        {
            std::string raw;
            ASSERT_TRUE(conn.readFrame(raw, ms(5000))) << "missing response " << i;
            auto resp = std::dynamic_pointer_cast<RpcResponse>(parseFrame(raw));
            ASSERT_NE(resp, nullptr);
            EXPECT_EQ(resp->msgType(), MsgType::RSP_RPC);
            EXPECT_EQ(resp->rcode(), RespCode::SUCCESS);
            got[resp->rid()] = resp->result().asString();
        }
        // 不断言响应顺序（同连接串行处理，顺序通常一致，但不是协议契约）
        ASSERT_EQ(got.size(), 2u);
        EXPECT_EQ(got["rid-1"], "x1");
        EXPECT_EQ(got["rid-2"], "y2");
    }

    // ---- 拆包：total_len 都没读齐时不响应；header 完整但 body 不完整也不响应 ----
    {
        RawConn conn(connectRaw(port, 5000));
        ASSERT_TRUE(conn.valid());
        const std::string frame = buildFrame(makeEchoRequest("rid-split", "s", 3));

        ASSERT_TRUE(conn.sendAll(frame.substr(0, 3), ms(2000)));
        EXPECT_FALSE(conn.pollIn(200)) << "response before length field complete";

        // 补齐 header（12B）与一半 body
        const size_t half = 12 + (frame.size() - 12) / 2;
        ASSERT_GT(half, 12u);
        ASSERT_TRUE(conn.sendAll(frame.substr(3, half - 3), ms(2000)));
        EXPECT_FALSE(conn.pollIn(200)) << "response before body complete";

        ASSERT_TRUE(conn.sendAll(frame.substr(half), ms(2000)));
        std::string raw;
        ASSERT_TRUE(conn.readFrame(raw, ms(5000)));
        auto resp = std::dynamic_pointer_cast<RpcResponse>(parseFrame(raw));
        ASSERT_NE(resp, nullptr);
        EXPECT_EQ(resp->rid(), "rid-split");
        EXPECT_EQ(resp->result().asString(), "s3");
        // 一条请求只对应一条响应
        EXPECT_FALSE(conn.pollIn(300));
    }

    // ---- 半包：body 差 1 字节不响应，补上最后 1 字节才响应 ----
    {
        RawConn conn(connectRaw(port, 5000));
        ASSERT_TRUE(conn.valid());
        const std::string frame = buildFrame(makeEchoRequest("rid-half", "h", 4));

        ASSERT_TRUE(conn.sendAll(frame.substr(0, frame.size() - 1), ms(2000)));
        EXPECT_FALSE(conn.pollIn(200)) << "response before last byte";

        ASSERT_TRUE(conn.sendAll(frame.substr(frame.size() - 1), ms(2000)));
        std::string raw;
        ASSERT_TRUE(conn.readFrame(raw, ms(5000)));
        auto resp = std::dynamic_pointer_cast<RpcResponse>(parseFrame(raw));
        ASSERT_NE(resp, nullptr);
        EXPECT_EQ(resp->rid(), "rid-half");
        EXPECT_EQ(resp->result().asString(), "h4");
    }
}

// =============================================================================
// T2：多请求并发 + 乱序响应下 rid 与 payload 不串号
// =============================================================================

TEST(TcpIntegrationTest, OutOfOrderResponsesMatchRequestId)
{
    constexpr size_t kCount = 8;
    FakeReverseServer fake(kCount);
    ASSERT_NE(fake.port(), 0);

    ClientStack stack(fake.port());
    // 不能探测：假服务端只 accept 一次，探测连接会被它当成真正的客户端
    ASSERT_TRUE(stack.connect(false)) << "client connect failed";

    auto conn = stack.client()->connection();
    ASSERT_NE(conn, nullptr);

    // Requestor 按 rid 建表匹配（requestor.hpp:42-82），所以本用例的真正价值是
    // 「真实 TCP 上倒序到达时，多路复用与回调分发没有串号/丢失」，而不是发现 FIFO bug
    std::vector<Requestor::AsyncResponse> futures;
    std::vector<std::string> rids;
    for (size_t i = 0; i < kCount; ++i)
    {
        const std::string rid = "r" + std::to_string(i);
        const std::string payload = "p" + std::to_string(i);
        auto req = makeEchoRequest(rid, payload, 0);
        req->setMethod("rev.echo"); // 假服务端不校验方法名，只回显 params
        Requestor::AsyncResponse fut;
        ASSERT_TRUE(stack.requestor()->send(conn, req, fut, ms(5000))) << "send " << rid;
        futures.push_back(std::move(fut));
        rids.push_back(rid);
    }

    for (size_t i = 0; i < kCount; ++i)
    {
        ASSERT_EQ(futures[i].wait_for(ms(10000)), std::future_status::ready) << "no response for " << rids[i];
        auto resp = std::dynamic_pointer_cast<RpcResponse>(futures[i].get());
        ASSERT_NE(resp, nullptr);
        const std::string expect_payload = "p" + std::to_string(i);
        EXPECT_EQ(resp->rid(), rids[i]);
        EXPECT_EQ(resp->rcode(), RespCode::SUCCESS);
        EXPECT_EQ(resp->result()["a"].asString(), expect_payload);
    }

    stack.shutdown();
    ASSERT_TRUE(fake.waitDone(ms(5000))) << "fake server: " << fake.error();
}

// =============================================================================
// T3：超时 + 迟到响应 + 两侧竞争
// =============================================================================

TEST(TcpIntegrationTest, TimeoutAndLateResponseRace)
{
    std::atomic<int> delay_ms{0};
    std::atomic<int> handled{0};

    const uint16_t port = pickFreePort();
    ASSERT_NE(port, 0);
    RealServer server(port, [&](RpcServer &srv)
                      { srv.registerProtoHandler<lcz_rpc::proto::EchoRequest, lcz_rpc::proto::EchoResponse>(
                            "tcp.slow_echo",
                            [&](const BaseConnection::ptr &, const lcz_rpc::proto::EchoRequest &req,
                                lcz_rpc::proto::EchoResponse *resp)
                            {
                                std::this_thread::sleep_for(
                                    std::chrono::milliseconds(delay_ms.load(std::memory_order_relaxed)));
                                resp->set_data(req.data());
                                handled.fetch_add(1, std::memory_order_relaxed);
                            }); });
    ASSERT_TRUE(server.ok()) << "server failed to start on port " << port;

    ClientStack stack(port);
    ASSERT_TRUE(stack.connect());
    auto conn = stack.client()->connection();
    ASSERT_NE(conn, nullptr);

    auto call = [&](const std::string &data, std::chrono::milliseconds timeout,
                    std::string &resp_data, RpcError &err)
    {
        lcz_rpc::proto::EchoRequest req;
        req.set_data(data);
        lcz_rpc::proto::EchoResponse resp;
        std::string error_code;
        const bool ok = stack.caller()->call_proto(conn, "tcp.slow_echo", req, &resp,
                                                   timeout, &error_code, &err);
        resp_data = ok ? resp.data() : std::string();
        return ok;
    };

    // ---- 确定性迟到：80ms 超时，服务端 400ms 后才回 ----
    // 迟到响应被 Requestor::onResponse 丢弃（requestor.hpp:52-61），无法直接观测，
    // 这里用「handler 完成计数 + 后续请求成功」间接证明：迟到的响应没有串到新请求上。
    delay_ms.store(400);
    {
        RpcError err = RpcError::OK;
        std::string resp_data;
        auto start = clk::now();
        const bool ok = call("late-1", ms(80), resp_data, err);
        auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(clk::now() - start);
        EXPECT_FALSE(ok);
        EXPECT_EQ(err, RpcError::TIMEOUT);
        EXPECT_LT(elapsed.count(), 400);
    }
    ASSERT_TRUE(waitUntil([&]()
                          { return handled.load() >= 1; },
                          ms(3000)))
        << "late response was never produced";

    delay_ms.store(0);
    {
        RpcError err = RpcError::OK;
        std::string resp_data;
        const bool ok = call("after-late", ms(3000), resp_data, err);
        EXPECT_TRUE(ok);
        EXPECT_EQ(err, RpcError::OK);
        EXPECT_EQ(resp_data, "after-late"); // 迟到响应没有污染这条新请求
    }

    // ---- 竞争：延迟贴着超时线扫一遍，两侧谁赢都要么成功要么明确 TIMEOUT ----
    const int delays[] = {40, 60, 70, 80, 90, 100, 120, 140, 160, 200};
    for (int d : delays)
    {
        const int before = handled.load();
        delay_ms.store(d);
        const std::string data = "race-" + std::to_string(d);
        RpcError err = RpcError::OK;
        std::string resp_data;
        auto start = clk::now();
        const bool ok = call(data, ms(80), resp_data, err);
        auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(clk::now() - start);
        EXPECT_LT(elapsed.count(), 580) << "delay=" << d;
        if (ok)
        {
            EXPECT_EQ(err, RpcError::OK);
            EXPECT_EQ(resp_data, data) << "delay=" << d;
        }
        else
        {
            EXPECT_EQ(err, RpcError::TIMEOUT) << "delay=" << d;
        }
        ASSERT_TRUE(waitUntil([&]()
                              { return handled.load() > before; },
                              ms(3000)))
            << "handler never ran for delay=" << d;
    }

    delay_ms.store(0);
    stack.shutdown();
}

// =============================================================================
// T4：服务端进程被 SIGKILL，在途请求有界失败
// =============================================================================

TEST(TcpIntegrationTest, ServerProcessKilledDuringCall)
{
#ifdef LCZ_TCP_FAULT_HELPER
    const uint16_t port = pickFreePort();
    ASSERT_NE(port, 0);

    int fds[2];
    ASSERT_EQ(::pipe(fds), 0);

    char port_buf[16];
    char fd_buf[16];
    std::snprintf(port_buf, sizeof(port_buf), "%u", static_cast<unsigned>(port));
    std::snprintf(fd_buf, sizeof(fd_buf), "%d", fds[1]);

    const pid_t pid = ::fork();
    ASSERT_GE(pid, 0);
    if (pid == 0)
    {
        // 子进程：只做 async-signal-safe 的操作后立刻 exec，不碰父进程的线程状态
        ::close(fds[0]);
        int devnull = ::open("/dev/null", O_WRONLY);
        if (devnull >= 0)
        {
            ::dup2(devnull, STDOUT_FILENO);
            ::dup2(devnull, STDERR_FILENO);
            ::close(devnull);
        }
        ::execl(LCZ_TCP_FAULT_HELPER, LCZ_TCP_FAULT_HELPER, port_buf, fd_buf,
                static_cast<char *>(nullptr));
        ::_exit(127);
    }
    ChildGuard child(pid);
    ::close(fds[1]);

    char c = 0;
    const bool ready = readByteDeadline(fds[0], c, ms(10000));
    ASSERT_TRUE(ready) << "helper did not report listening (exited early?)";
    ASSERT_EQ(c, 'R');

    ClientStack stack(port);
    ASSERT_TRUE(stack.connect());
    auto conn = stack.client()->connection();
    ASSERT_NE(conn, nullptr);

    // 在后台线程发起一个 1.5s 超时的慢请求；handler 进入后写 'G'
    RpcError call_err = RpcError::OK;
    bool call_ok = true;
    std::chrono::milliseconds call_elapsed{0};
    std::thread call_thread([&]()
                            {
        lcz_rpc::proto::EchoRequest req;
        req.set_data("sigkill");
        lcz_rpc::proto::EchoResponse resp;
        std::string error_code;
        auto start = clk::now();
        call_ok = stack.caller()->call_proto(conn, "tcp.slow_echo", req, &resp,
                                             ms(1500), &error_code, &call_err);
        call_elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(clk::now() - start); });

    c = 0;
    const bool in_handler = readByteDeadline(fds[0], c, ms(5000)) && c == 'G';

    int status = 0;
    ASSERT_EQ(child.killAndReap(&status), pid);
    call_thread.join();

    EXPECT_TRUE(in_handler) << "request never reached the slow handler before kill";
    EXPECT_FALSE(call_ok);
    // 当前实现没有「连接断开时通知在途请求」的路径，请求只能等调用方超时
    EXPECT_EQ(call_err, RpcError::TIMEOUT);
    EXPECT_LT(call_elapsed.count(), 2500);
    EXPECT_TRUE(WIFSIGNALED(status));
    if (WIFSIGNALED(status))
        EXPECT_EQ(WTERMSIG(status), SIGKILL);

    // 连接已死：后续调用必须快速失败，而不是再等一个完整超时
    ASSERT_TRUE(waitUntil([&]()
                          { return !stack.client()->connected(); },
                          ms(3000)))
        << "client never noticed the peer death";
    EXPECT_EQ(stack.client()->connection(), nullptr);
    {
        lcz_rpc::proto::EchoRequest req;
        req.set_data("after-kill");
        lcz_rpc::proto::EchoResponse resp;
        std::string error_code;
        RpcError err = RpcError::OK;
        auto start = clk::now();
        const bool ok = stack.caller()->call_proto(conn, "tcp.slow_echo", req, &resp,
                                                   ms(1000), &error_code, &err);
        auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(clk::now() - start);
        EXPECT_FALSE(ok);
        EXPECT_LT(elapsed.count(), 500);
        EXPECT_EQ(err, RpcError::CONN_CLOSED);
    }

    stack.shutdown();
    ::close(fds[0]);
#else
    GTEST_SKIP() << "LCZ_TCP_FAULT_HELPER 未定义：辅助进程未构建";
#endif
}

// =============================================================================
// T5：大帧、非法帧、超长不完整帧
// =============================================================================

TEST(TcpIntegrationTest, LargeFrameAndInvalidFrames)
{
    const uint16_t port = pickFreePort();
    ASSERT_NE(port, 0);
    RealServer server(port, [](RpcServer &srv)
                      { registerJsonEcho(srv, "tcp.echo"); });
    ASSERT_TRUE(server.ok()) << "server failed to start on port " << port;

    // ---- 1MB 完整帧正常往返 ----
    // 上限用 1MB 而不是 ≥10MB：服务端检查的是「帧不完整时缓冲区可读字节 > 10MB」
    // （net.hpp:298-307），≥10MB 的完整帧在流式到达途中也会被判超限
    {
        RawConn conn(connectRaw(port, 5000));
        ASSERT_TRUE(conn.valid());
        const std::string big(1024 * 1024, 'A');
        const std::string frame = buildFrame(makeEchoRequest("big-1", big, 0));
        ASSERT_LT(frame.size(), 10u * 1024 * 1024);
        ASSERT_TRUE(conn.sendAll(frame, ms(15000)));

        std::string raw;
        ASSERT_TRUE(conn.readFrame(raw, ms(15000)));
        auto resp = std::dynamic_pointer_cast<RpcResponse>(parseFrame(raw));
        ASSERT_NE(resp, nullptr);
        EXPECT_EQ(resp->rid(), "big-1");
        EXPECT_EQ(resp->result().asString(), big + "0");
    }

    // ---- 非法 MsgType：MessageFactory::create 返回 nullptr，服务端关闭连接 ----
    // 「未知类型关闭」有两层：越界 msgtype 在 LVProtocol::onMessage 失败；
    // 合法但未注册的类型在 Dispacher::onMessage（模块级 test_dispacher.cc 已覆盖），
    // 这里只测越界值
    {
        RawConn conn(connectRaw(port, 5000));
        ASSERT_TRUE(conn.valid());
        int32_t total_len = 8; // msgtype(4) + id_len(4)，无 id、无 body
        int32_t msgtype = 99;
        int32_t id_len = 0;
        uint32_t fields[3] = {htonl(total_len), htonl(msgtype), htonl(id_len)};
        std::string frame(reinterpret_cast<const char *>(fields), sizeof(fields));
        (void)conn.sendAll(frame, ms(2000));
        EXPECT_TRUE(conn.waitEof(ms(5000))) << "server did not close on unknown MsgType";
    }

    // ---- 超 10MB 的不完整帧：可读字节越限后服务端关闭连接 ----
    {
        RawConn conn(connectRaw(port, 5000));
        ASSERT_TRUE(conn.valid());
        int32_t total_len = 12 * 1024 * 1024; // 声明 12MB，实际只发 ~10.5MB，帧永远不完整
        int32_t msgtype = static_cast<int32_t>(MsgType::REQ_RPC);
        int32_t id_len = 0;
        uint32_t fields[3] = {htonl(total_len), htonl(msgtype), htonl(id_len)};
        std::string payload(reinterpret_cast<const char *>(fields), sizeof(fields));
        payload.append(10 * 1024 * 1024 + 64 * 1024, 'x');
        // 服务端在读到 10MB 后会关闭；发送中途遇到 RST 是预期结果，忽略返回值
        (void)conn.sendAll(payload, ms(10000));
        EXPECT_TRUE(conn.waitEof(ms(10000))) << "server did not close on oversized frame";
    }

    // ---- 前三条不能弄坏服务端：新连接上的正常小请求必须成功 ----
    {
        RawConn conn(connectRaw(port, 5000));
        ASSERT_TRUE(conn.valid());
        ASSERT_TRUE(conn.sendAll(buildFrame(makeEchoRequest("still-alive", "ok", 5)), ms(5000)));
        std::string raw;
        ASSERT_TRUE(conn.readFrame(raw, ms(5000)));
        auto resp = std::dynamic_pointer_cast<RpcResponse>(parseFrame(raw));
        ASSERT_NE(resp, nullptr);
        EXPECT_EQ(resp->result().asString(), "ok5");
    }
}

// =============================================================================
// T6：服务端断连、不自动重连、手动重连；服务端重启后旧 client 仍不重连
// =============================================================================

TEST(TcpIntegrationTest, DirectClientDoesNotReconnectAfterServerRestart)
{
    const uint16_t port = pickFreePort();
    ASSERT_NE(port, 0);
    auto server = std::make_unique<RealServer>(port, [](RpcServer &srv)
                                               { registerJsonEcho(srv, "tcp.echo"); });
    ASSERT_TRUE(server->ok()) << "server failed to start on port " << port;

    ClientStack stack(port);
    ASSERT_TRUE(stack.connect());
    auto conn = stack.client()->connection();
    ASSERT_NE(conn, nullptr);
    {
        std::string result;
        ASSERT_TRUE(jsonEcho(conn, stack.caller(), "before", 1, result, ms(5000)));
        EXPECT_EQ(result, "before1");
    }

    // 让服务端主动断开这条连接：发一个越界 MsgType，服务端在 LVProtocol
    // 解析失败后关闭对应连接（不会影响监听端口，也不会波及其它连接）
    {
        auto bad = MessageFactory::create<RpcRequest>();
        bad->setId("bad-frame");
        bad->setMethod("tcp.echo");
        bad->setParams(makeEchoParams("x", 0));
        bad->setMsgType(static_cast<MsgType>(99));
        ASSERT_TRUE(stack.client()->send(bad));
    }
    ASSERT_TRUE(waitUntil([&]()
                          { return !stack.client()->connected(); },
                          ms(5000)))
        << "server-side disconnect was not observed";
    EXPECT_EQ(stack.client()->connection(), nullptr);

    // 不自动重连：等一段时间后仍然断开
    std::this_thread::sleep_for(std::chrono::milliseconds(400));
    EXPECT_FALSE(stack.client()->connected());
    EXPECT_EQ(stack.client()->connection(), nullptr);

    // 服务端仍活着：另一个 client 可以正常调用
    {
        ClientStack other(port);
        ASSERT_TRUE(other.connect());
        auto other_conn = other.client()->connection();
        ASSERT_NE(other_conn, nullptr);
        std::string result;
        ASSERT_TRUE(jsonEcho(other_conn, other.caller(), "other", 2, result, ms(5000)));
        EXPECT_EQ(result, "other2");
        other.shutdown();
    }

    // 手动重连可用：断开不是终态，只是需要显式 connect()
    stack.client()->connect();
    ASSERT_TRUE(stack.client()->connected());
    {
        auto reconn = stack.client()->connection();
        ASSERT_NE(reconn, nullptr);
        std::string result;
        ASSERT_TRUE(jsonEcho(reconn, stack.caller(), "again", 3, result, ms(5000)));
        EXPECT_EQ(result, "again3");
    }

    // 主动断开后真正拆掉服务端（此时服务端无活连接，可以安全析构）
    stack.shutdown();
    ASSERT_TRUE(waitUntil([&]()
                          { return !stack.client()->connected(); },
                          ms(3000)));
    server->stopAndDestroy();
    ASSERT_TRUE(waitUntil([&]()
                          { return canBind(port); },
                          ms(3000)))
        << "old listener still holds port " << port;

    // 同端口重启服务端：旧 client 不会自动重连，新 client 正常
    server = std::make_unique<RealServer>(port, [](RpcServer &srv)
                                          { registerJsonEcho(srv, "tcp.echo"); });
    ASSERT_TRUE(server->ok()) << "server failed to restart on port " << port;
    std::this_thread::sleep_for(std::chrono::milliseconds(300));
    EXPECT_FALSE(stack.client()->connected());
    EXPECT_EQ(stack.client()->connection(), nullptr);

    {
        ClientStack fresh(port);
        ASSERT_TRUE(fresh.connect());
        auto fresh_conn = fresh.client()->connection();
        ASSERT_NE(fresh_conn, nullptr);
        std::string result;
        ASSERT_TRUE(jsonEcho(fresh_conn, fresh.caller(), "fresh", 4, result, ms(5000)));
        EXPECT_EQ(result, "fresh4");
        fresh.shutdown();
    }
}

// =============================================================================
// T7：共享 client 的并发发送与关闭行为
// =============================================================================

TEST(TcpIntegrationTest, SharedClientConcurrentSendAndClose)
{
    constexpr int kThreads = 8;
    constexpr int kPerThread = 25;

    // ---- 第一段：RpcClient 被多个线程并发调用（异步 future 重载） ----
    // 异步 future 重载走 Requestor 的回调发送路径，没有 runAfter，
    // 避开 TimerQueue::_next_id 在多线程下自增的数据竞争
    {
        ScopedEnv env_retry("LCZ_RETRY_MAX_RETRIES", "0");
        ScopedEnv env_cb("LCZ_CB_MIN_CALLS", "1000");

        const uint16_t port = pickFreePort();
        ASSERT_NE(port, 0);
        RealServer server(port, [](RpcServer &srv)
                          { registerJsonEcho(srv, "tcp.echo"); });
        ASSERT_TRUE(server.ok()) << "server failed to start on port " << port;

        RpcClient client(false, "127.0.0.1", static_cast<int>(port));
        std::atomic<int> ok{0};
        std::atomic<int> fail{0};
        std::vector<std::thread> threads;
        threads.reserve(kThreads);
        for (int t = 0; t < kThreads; ++t)
        {
            threads.emplace_back([&client, &ok, &fail, t]()
                                 {
                for (int i = 0; i < kPerThread; ++i)
                {
                    const std::string payload = "t" + std::to_string(t) + "-" + std::to_string(i);
                    Json::Value params = makeEchoParams(payload, 0);
                    RpcCaller::RpcAsyncRespose fut;
                    bool call_ok = client.call("tcp.echo", params, fut);
                    std::string got;
                    if (call_ok)
                    {
                        try
                        {
                            got = fut.get().asString(); // future 直接就是 result
                        }
                        catch (...)
                        {
                            call_ok = false;
                        }
                    }
                    if (call_ok && got == payload + "0")
                        ok.fetch_add(1);
                    else
                        fail.fetch_add(1);
                } });
        }
        for (auto &th : threads)
            th.join();

        EXPECT_EQ(ok.load(), kThreads * kPerThread);
        EXPECT_EQ(fail.load(), 0);
    }

    // ---- 第二段：关闭期间仍有线程在 send，直接压 _connection 的读 vs reset
    // 与 MuduoConnection::_open 的发送 vs 关闭（net.hpp 最小修复守住的路径） ----
    {
        const uint16_t port = pickFreePort();
        ASSERT_NE(port, 0);
        RealServer server(port, [](RpcServer &srv)
                          { registerJsonEcho(srv, "tcp.echo"); });
        ASSERT_TRUE(server.ok()) << "server failed to start on port " << port;

        // 不设 messageCallback：响应到达后被丢弃，避免制造 Requestor 未命中日志
        auto client = ClientFactory::create("127.0.0.1", static_cast<int>(port));
        ASSERT_TRUE(waitListening(port, ms(3000)));
        client->connect();
        ASSERT_TRUE(client->connected());

        std::atomic<bool> stop{false};
        std::atomic<int> sent{0};
        std::vector<std::thread> threads;
        for (int t = 0; t < 4; ++t)
        {
            threads.emplace_back([&, t]()
                                 {
                int seq = 0;
                while (!stop.load(std::memory_order_relaxed))
                {
                    auto req = makeEchoRequest("close-" + std::to_string(t) + "-" + std::to_string(seq++), "p", 0);
                    client->send(req); // 连接关闭后返回 false，这里只关心不崩溃
                    sent.fetch_add(1, std::memory_order_relaxed);
                    std::this_thread::sleep_for(std::chrono::microseconds(200));
                } });
        }

        std::this_thread::sleep_for(std::chrono::milliseconds(100));
        auto start = clk::now();
        client->shutdown(); // 修复后会等到 loop 线程真正完成连接清理
        auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(clk::now() - start);
        stop.store(true);
        for (auto &th : threads)
            th.join();

        EXPECT_LT(elapsed.count(), 3000);
        EXPECT_GT(sent.load(), 0);
        EXPECT_FALSE(client->connected());
        EXPECT_EQ(client->connection(), nullptr);
    }
}

TEST(TcpIntegrationTest, RefusedConnectReturnsAndCanRetry)
{
    auto port = pickFreePort();
    ASSERT_NE(port, 0);
    lcz_rpc::MuduoClient client("127.0.0.1", port);
    auto start = std::chrono::steady_clock::now();
    EXPECT_FALSE(client.connectFor(ms(100)));
    EXPECT_LT(std::chrono::steady_clock::now() - start, ms(2000));
    RealServer server(port, [](RpcServer &srv) { registerJsonEcho(srv, "tcp.echo"); });
    ASSERT_TRUE(server.ok());
    EXPECT_TRUE(client.connectFor(ms(2000)));
    client.shutdown();
}
