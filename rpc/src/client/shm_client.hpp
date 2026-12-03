#pragma once
// shm_client.hpp — 共享内存 Transport Client 端（支持多客户端）
// connect() 流程：
//   1. socket + connect Unix socket
//   2. handshake_client 交换 eventfd + 接收 SHM 名字
//   3. channel.open(shm_name)
//   4. 后台线程 epoll 监听 resp_notify_fd → drain_responses → _cb_message 派发
//
// send(): 序列化 → write_request（内部发布后恰好通知 Server 一次）
//
// 线程模型：send() 可被多个业务线程并发调用，同一 client 的发送由通道写锁
//           串行化；要真并发请每线程一个 client。connect()/shutdown() 不得与
//           send() 并发，生命周期由调用方保证。

#include "general/abstract.hpp"
#include "general/shm_channel.hpp"
#include "general/shm_connection.hpp"
#include "general/message.hpp"
#include "general/log_system/lcz_log.h"
#include <sys/epoll.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>
#include <cstdlib>
#include <thread>
#include <atomic>
#include <stop_token>

namespace lcz_rpc
{

    class ShmClient : public BaseClient
    {
    public:
        // notify_path: Server 的 Unix socket 路径（只需知道去哪 connect）
        ShmClient(const std::string &notify_path = "lcz_shm_notify")
            : _notify_path(notify_path)
        {
            // 有界等待预算可调：0 = 立即失败（把背压交给上层重试）
            if (const char *env = std::getenv("LCZ_SHM_WRITE_WAIT_MS"))
                _write_wait_ms = std::atoi(env);
        }

        void connect() override
        {
            // 1. connect Unix socket
            int conn_fd = socket(AF_UNIX, SOCK_STREAM, 0);
            if (conn_fd < 0)
            {
                LCZ_ERROR("[ShmClient] socket failed errno=%d", errno);
                return;
            }

            struct sockaddr_un addr = {};
            addr.sun_family = AF_UNIX;
            strncpy(addr.sun_path, _notify_path.c_str(), sizeof(addr.sun_path) - 1);
            if (::connect(conn_fd, (struct sockaddr *)&addr, sizeof(addr)) < 0)
            {
                LCZ_ERROR("[ShmClient] connect %s failed errno=%d (server 是否已启动?)",
                          _notify_path.c_str(), errno);
                close(conn_fd);
                return;
            }

            // 2. 握手：交换 eventfd + 接收 SHM 名字
            int req_fd = -1, resp_fd = -1;
            if (!ShmChannel::handshake_client(conn_fd, req_fd, resp_fd, _shm_name))
            {
                LCZ_ERROR("[ShmClient] handshake failed");
                close(conn_fd);
                return;
            }
            // conn_fd 不关闭：它是会话存活通道，服务端靠它感知本客户端退出
            // （shutdown/destroy 时关闭），并由 set_peer_fd 接管所有权。

            // 3. 打开 Server 分配的 SHM
            if (!_channel.open(_shm_name))
            {
                LCZ_ERROR("[ShmClient] open %s failed", _shm_name.c_str());
                close(req_fd);
                close(resp_fd);
                close(conn_fd);
                return;
            }
            _channel.set_req_notify_fd(req_fd);
            _channel.set_resp_notify_fd(resp_fd);
            _channel.set_peer_fd(conn_fd);

            auto conn = std::make_shared<ShmConnection>();
            conn->setName("shm_client_" + _shm_name);
            conn->setSender([this](const BaseMessage::ptr &msg)
                            { return send(msg); });
            _conn = conn;
            if (_cb_connection)
                _cb_connection(conn);

            _worker = std::jthread([this](std::stop_token st)
                                   { responseLoop(st); });
            LCZ_INFO("[ShmClient] connected, shm=%s req_fd=%d resp_fd=%d",
                     _shm_name.c_str(), req_fd, resp_fd);
        }

        bool send(const BaseMessage::ptr &msg) override
        {
            if (!_channel.is_open())
            {
                if (_conn)
                {
                    _conn->setLastSendError(RpcError::CONN_CLOSED);
                    _conn->markDead();
                }
                return false;
            }
            // 后台线程已判定对端消失：不再往无人消费的 ring 里写
            if (_conn && !_conn->connected())
            {
                _conn->setLastSendError(RpcError::CONN_CLOSED);
                return false;
            }

            std::string body = msg->serialize();
            // 单帧超过 ring 容量：配置/载荷问题，重试不会变好
            if (body.size() + 8 > _channel.req_capacity())
            {
                LCZ_ERROR("[ShmClient] message too large: %zu bytes > ring capacity %zu",
                          body.size() + 8, _channel.req_capacity());
                if (_conn)
                    _conn->setLastSendError(RpcError::SERVICE_ERROR);
                return false;
            }

            bool ok = _channel.write_request(body, msg->msgType(), _write_wait_ms);
            if (!ok)
            {
                if (_conn)
                {
                    if (!_channel.is_open())
                    {
                        _conn->setLastSendError(RpcError::CONN_CLOSED);
                        _conn->markDead();
                    }
                    else
                    {
                        // ring 满/等待超时是本地过载，不是对端故障：可退避，不计熔断
                        _conn->setLastSendError(RpcError::BACKOFF);
                    }
                }
                return false;
            }
            // write_request 发布成功后已通知一次，调用方不再补 notify
            return true;
        }

        void shutdown() override
        {
            _worker.request_stop();
            // 唤醒阻塞在 epoll_wait 上的响应线程，避免每次 shutdown 最坏多等 500ms
            _channel.notify_resp();
            if (_worker.joinable())
                _worker.join();
            if (_conn) _conn->markDead();
            _channel.destroy(); // 关闭 eventfd / 段映射，并关闭会话存活 socket
        }

        BaseConnection::ptr connection() override { return _conn; }
        bool connected() override { return _channel.is_open() && _conn && _conn->connected(); }
        ~ShmClient() { shutdown(); }

    private:
        void responseLoop(std::stop_token st)
        {
            int epfd = epoll_create1(0);
            struct epoll_event ev;
            ev.events = EPOLLIN;
            ev.data.fd = _channel.resp_notify_fd();
            epoll_ctl(epfd, EPOLL_CTL_ADD, _channel.resp_notify_fd(), &ev);

            std::string body;
            lcz_rpc::MsgType type;
            const int resp_fd = _channel.resp_notify_fd();
            LCZ_INFO("[ShmClient] responseLoop started, resp_fd=%d", resp_fd);
            while (!st.stop_requested())
            {
                struct epoll_event events[1];
                int n = epoll_wait(epfd, events, 1, 500);
                if (n < 0)
                    break;

                // 每 500ms 超时醒一次：Server 崩溃或已 shutdown 时把连接标死，
                // 否则 connected() 永远为 true，发现/心跳路径会一直往死通道里写。
                if (n == 0 && !_channel.peerAlive())
                {
                    LCZ_ERROR("[ShmClient] server is gone (shm=%s), marking connection dead", _shm_name.c_str());
                    if (_conn) _conn->markDead();
                    break;
                }

                if (n > 0)
                {
                    uint64_t val;
                    ssize_t __attribute__((unused)) _rd = ::read(resp_fd, &val, sizeof(val));
                }

                while (_channel.read_response(body, type))
                {
                    auto msg = MessageFactory::create(type);
                    if (msg && msg->unserialize(body))
                    {
                        msg->setMsgType(type);
                        if (_cb_message)
                            _cb_message(_conn, msg);
                    }
                }
            }
            if (!st.stop_requested() && _conn)
                _conn->markDead(); // epoll 出错等非主动退出
            close(epfd);
        }

        ShmChannel _channel;
        ShmConnection::ptr _conn;
        std::string _notify_path;
        std::string _shm_name; // 握手后由 Server 分配
        std::jthread _worker;
        int _write_wait_ms = SHM_REQUEST_WAIT_MS; // ring 满时的有界等待预算（LCZ_SHM_WRITE_WAIT_MS 可覆盖）
    };

} // namespace lcz_rpc
