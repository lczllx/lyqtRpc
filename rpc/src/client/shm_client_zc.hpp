#pragma once
// shm_client_zc.hpp — 零拷贝 SHM Client，多客户端
//
// 线程模型：send() 可被多个业务线程并发调用，同一 client 的发送由通道写锁
//           串行化；要真并发请每线程一个 client。connect()/shutdown() 不得与
//           send() 并发，生命周期由调用方保证。

#include "general/abstract.hpp"
#include "general/shm_channel.hpp"
#include "general/shm_connection.hpp"
#include "general/shm_zc_adaptor.hpp"
#include "general/message.hpp"
#include "general/log_system/lcz_log.h"
#include "rpc_message_generated.h"
#include <sys/epoll.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>
#include <cstdlib>
#include <exception>
#include <functional>
#include <span>
#include <string_view>
#include <thread>
#include <atomic>
#include <stop_token>

namespace lcz_rpc
{

    class ShmClientZc : public BaseClient
    {
    public:
        ShmClientZc(const std::string &notify_path = "lcz_shm_zc_notify")
            : _notify_path(notify_path), _direct_write(!flat_direct_write_disabled())
        {
            if (const char *env = std::getenv("LCZ_SHM_WRITE_WAIT_MS"))
                _write_wait_ms = std::atoi(env);
        }

        void connect() override
        {
            int conn_fd = socket(AF_UNIX, SOCK_STREAM, 0);
            if (conn_fd < 0)
            {
                LCZ_ERROR("[ShmClientZc] socket failed errno=%d", errno);
                return;
            }
            struct sockaddr_un addr = {};
            addr.sun_family = AF_UNIX;
            strncpy(addr.sun_path, _notify_path.c_str(), sizeof(addr.sun_path) - 1);
            if (::connect(conn_fd, (struct sockaddr *)&addr, sizeof(addr)) < 0)
            {
                LCZ_ERROR("[ShmClientZc] connect %s failed errno=%d", _notify_path.c_str(), errno);
                close(conn_fd);
                return;
            }

            int req_fd = -1, resp_fd = -1;
            if (!ShmChannel::handshake_client(conn_fd, req_fd, resp_fd, _shm_name))
            {
                LCZ_ERROR("[ShmClientZc] handshake failed");
                close(conn_fd);
                return;
            }
            // conn_fd 不关闭：它是会话存活通道，服务端靠它感知本客户端退出
            // （shutdown/destroy 时关闭），并由 set_peer_fd 接管所有权。

            if (!_channel.open(_shm_name))
            {
                LCZ_ERROR("[ShmClientZc] open %s failed", _shm_name.c_str());
                close(req_fd);
                close(resp_fd);
                close(conn_fd);
                return;
            }
            _channel.set_req_notify_fd(req_fd);
            _channel.set_resp_notify_fd(resp_fd);
            _channel.set_peer_fd(conn_fd);

            auto conn = std::make_shared<ShmConnection>();
            conn->setName("shm_client_zc_" + _shm_name);
            conn->setSender([this](const BaseMessage::ptr &msg)
                            { return send(msg); });
            _conn = conn;
            if (_cb_connection)
                _cb_connection(conn);

            _worker = std::jthread([this](std::stop_token st)
                                   { responseLoop(st); });
            LCZ_INFO("[ShmClientZc] connected, shm=%s", _shm_name.c_str());
        }

        // 发送一个 FlatBuffers 请求：params 为原始字节，不做 JSON 序列化/校验。
        // 与 send() 共用同一条写路径（ring 内直接构建 + 堆 builder 回退），
        // 并发契约也与 send() 相同：多线程调用由通道写锁串行化。
        bool send_flat(std::string_view id, std::string_view method,
                       std::string_view trace_id, std::string_view span_id,
                       std::span<const uint8_t> params)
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

            auto build_request = [&](flatbuffers::FlatBufferBuilder &builder)
            {
                auto fid = flat_create_string(builder, id);
                auto fmethod = flat_create_string(builder, method);
                auto ftrace = flat_create_string(builder, trace_id);
                auto fspan = flat_create_string(builder, span_id);
                auto fparams = flat_create_bytes(builder, params);
                builder.Finish(fb::CreateRpcRequest(builder, fid, fmethod, ftrace, fspan, fparams));
            };

            // 4a 快路径：FlatBuffers 直接构建在 ring 预留区内，payload 0 拷贝。
            // builder 反向构建留下 prefix 空隙，由 commit_at 写成 PAD 帧。
            // 上界放不进 ring 时跳过；分配越界或 prefix 非法时 abort 预留，
            // 下面回退到堆 builder + flat_write_body，不发布半帧。
            const size_t bound = flat_request_bound(id.size(), method.size(), trace_id.size(),
                                                    span_id.size(), params.size());
            if (_direct_write && bound + 16 + 8 <= _channel.req_capacity())
            {
                auto res = _channel.reserve_request(bound + 16, _write_wait_ms);
                if (!res)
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
                            // ring 满/等待超时：本地过载，可退避，不计熔断
                            _conn->setLastSendError(RpcError::BACKOFF);
                        }
                    }
                    return false;
                }
                try
                {
                    std::span<char> body_span = res->body();
                    std::span<char> arena_span = flat_arena(body_span);
                    if (arena_span.empty())
                        throw std::bad_alloc{};
                    // 整个 arena 一次性交给 builder：上界内不会再有第二次分配
                    RingBufAllocator alloc(arena_span);
                    flatbuffers::FlatBufferBuilder builder(arena_span.size(), &alloc, false, 8);
                    build_request(builder);
                    size_t size = builder.GetSize();
                    size_t prefix = static_cast<size_t>(
                        builder.GetBufferPointer() -
                        reinterpret_cast<const uint8_t *>(body_span.data()));
                    if (res->commit_at(prefix, size, MsgType::REQ_RPC_FLAT))
                        return true; // 发布 + 通知已由 commit_at 完成
                }
                catch (const std::bad_alloc &)
                {
                    // 上界估小或预留区不足：res 析构时 abort，回退堆 builder
                }
            }

            LCZ_SHM_PROFILE_ADD(fallbacks, 1);
            flatbuffers::FlatBufferBuilder builder(256);
            build_request(builder);
            std::string body(reinterpret_cast<const char *>(builder.GetBufferPointer()),
                             builder.GetSize());
            // 单帧超过 ring 容量：重试不会变好，直接按配置/载荷错误上报
            if (body.size() + 8 > _channel.req_capacity())
            {
                LCZ_ERROR("[ShmClientZc] message too large: %zu bytes > ring capacity %zu",
                          body.size() + 8, _channel.req_capacity());
                if (_conn)
                    _conn->setLastSendError(RpcError::SERVICE_ERROR);
                return false;
            }

            bool ok = flat_write_body(_channel, true, body, MsgType::REQ_RPC_FLAT, _write_wait_ms);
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
                        // ring 满/等待超时：本地过载，可退避，不计熔断
                        _conn->setLastSendError(RpcError::BACKOFF);
                    }
                }
                return false;
            }
            // write_request 发布成功后已通知一次，调用方不再补 notify
            return true;
        }

        bool send(const BaseMessage::ptr &msg) override
        {
            auto req = std::dynamic_pointer_cast<RpcRequest>(msg);
            if (!req)
            {
                if (_conn)
                    _conn->setLastSendError(RpcError::SERVICE_ERROR);
                return false;
            }
            std::string params_json;
            JSON::serialize(req->params(), params_json);
            return send_flat(req->rid(), req->method(), req->trace_id(), req->span_id(),
                             std::span<const uint8_t>(
                                 reinterpret_cast<const uint8_t *>(params_json.data()),
                                 params_json.size()));
        }

        // 设置后，RSP_RPC_FLAT 直接映射成 fb::RpcResponse 交给回调，不构造
        // RpcResponse、不做 JSON 反序列化。视图只在回调期间有效，必须同步消费。
        // 必须在 connect() 之前设置。
        using FlatResponseHandler = std::function<void(const fb::RpcResponse &resp)>;
        void setFlatResponseHandler(FlatResponseHandler handler)
        {
            _flat_response_handler = std::move(handler);
        }

        void shutdown() override
        {
            _worker.request_stop();
            // 响应线程阻塞在 500ms 的 epoll_wait 上；写一次自己的 eventfd 让它
            // 立刻醒来看 stop 标志，避免每次 shutdown 最坏多等 500ms。
            _channel.notify_resp();
            if (_worker.joinable())
                _worker.join();
            if (_conn) _conn->markDead();
            _channel.destroy(); // 关闭 eventfd / 段映射，并关闭会话存活 socket
        }

        BaseConnection::ptr connection() override { return _conn; }
        bool connected() override { return _channel.is_open() && _conn && _conn->connected(); }
        ~ShmClientZc() { shutdown(); }

    private:
        void responseLoop(std::stop_token st)
        {
            int epfd = epoll_create1(0);
            struct epoll_event ev;
            ev.events = EPOLLIN;
            ev.data.fd = _channel.resp_notify_fd();
            epoll_ctl(epfd, EPOLL_CTL_ADD, _channel.resp_notify_fd(), &ev);

            const int resp_fd = _channel.resp_notify_fd();
            LCZ_INFO("[ShmClientZc] responseLoop started, resp_fd=%d", resp_fd);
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
                    LCZ_ERROR("[ShmClientZc] server is gone (shm=%s), marking connection dead", _shm_name.c_str());
                    if (_conn) _conn->markDead();
                    break;
                }
                if (n > 0)
                {
                    uint64_t val;
                    (void)::read(resp_fd, &val, sizeof(val));
                }

                while (auto lease = _channel.try_read_response_view())
                {
                    if (lease->type() == MsgType::RSP_RPC_FLAT && _flat_response_handler)
                    {
                        // 专用零拷贝路径：响应视图直接交给回调，不构造消息对象
                        ShmZcReader reader(lease->body());
                        auto *fresp = reader.as<lcz_rpc::fb::RpcResponse>();
                        if (fresp)
                        {
                            try
                            {
                                _flat_response_handler(*fresp);
                            }
                            catch (const std::exception &e)
                            {
                                LCZ_ERROR("[ShmClientZc] flat response handler threw: %s", e.what());
                            }
                            catch (...)
                            {
                                LCZ_ERROR("[ShmClientZc] flat response handler threw an unknown exception");
                            }
                        }
                        // 回调同步消费完视图，解 pin 再处理下一帧
                        lease->release();
                        continue;
                    }

                    BaseMessage::ptr base_msg;
                    if (lease->type() == MsgType::RSP_RPC_FLAT)
                    {
                        // FlatBuffers 直接映射 ring，不拷贝 body
                        ShmZcReader reader(lease->body());
                        auto *fresp = reader.as<lcz_rpc::fb::RpcResponse>();
                        if (fresp)
                        {
                            auto json_resp = MessageFactory::create<RpcResponse>();
                            json_resp->setId(ShmZcReader::strval(fresp->id()));
                            json_resp->setRcode(static_cast<RespCode>(fresp->rcode()));
                            json_resp->setMsgType(MsgType::RSP_RPC);
                            if (fresp->result() && fresp->result()->size() > 0)
                            {
                                std::string rs(reinterpret_cast<const char *>(fresp->result()->data()),
                                               fresp->result()->size());
                                Json::Value rv;
                                if (JSON::deserialize(rs, rv))
                                    json_resp->setResult(rv);
                            }
                            base_msg = json_resp;
                        }
                    }
                    // 视图里的字段已拷进消息对象，派发前解 pin，不跨回调占用 ring
                    lease->release();
                    if (base_msg && _cb_message)
                        _cb_message(_conn, base_msg);
                }
            }
            if (!st.stop_requested() && _conn)
                _conn->markDead(); // epoll 出错等非主动退出
            close(epfd);
        }

        ShmChannel _channel;
        ShmConnection::ptr _conn;
        std::string _notify_path;
        std::string _shm_name;
        std::jthread _worker;
        int _write_wait_ms = SHM_REQUEST_WAIT_MS; // ring 满时的有界等待预算（LCZ_SHM_WRITE_WAIT_MS 可覆盖）
        bool _direct_write = true;                // LCZ_SHM_DISABLE_DIRECT_WRITE=1 时强制走堆 builder 回退
        FlatResponseHandler _flat_response_handler; // 设置后 RSP_RPC_FLAT 走专用零拷贝路径
    };

} // namespace lcz_rpc
