#pragma once
// shm_server_zc.hpp — FlatBuffers 零拷贝 SHM Server，worker 线程池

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
#include <sys/time.h>
#include <unistd.h>
#include <atomic>
#include <exception>
#include <functional>
#include <span>
#include <string_view>
#include <thread>
#include <stop_token>
#include <vector>
#include <unordered_map>
#include <mutex>
#include <shared_mutex>

namespace lcz_rpc
{

    // 响应构建与发布：JSON 桥接和 FlatResponseWriter 共用同一条写路径。
    // 成功返回 true；环满/超长/构建 OOM 时返回 false，且不发布半帧。
    inline bool flat_send_response(ShmChannel &channel, bool direct_write, int wait_ms,
                                   std::string_view id, int rcode,
                                   std::span<const uint8_t> result)
    {
        auto build_response = [&](flatbuffers::FlatBufferBuilder &builder)
        {
            auto fid = flat_create_string(builder, id);
            auto rv = flat_create_bytes(builder, result);
            builder.Finish(fb::CreateRpcResponse(builder, fid, rcode, rv));
        };

        // 4a 快路径：响应直接构建在响应 ring 的预留区内（0 拷贝），
        // 反向构建留下的 prefix 空隙由 commit_at 写成 PAD 帧。
        // 分配越界/prefix 非法时 abort 预留，回退到堆 builder + flat_write_body。
        const size_t bound = flat_response_bound(id.size(), result.size());
        if (direct_write && bound + 16 + 8 <= channel.resp_capacity())
        {
            auto res = channel.reserve_response(bound + 16, wait_ms);
            if (res)
            {
                try
                {
                    std::span<char> body_span = res->body();
                    std::span<char> arena_span = flat_arena(body_span);
                    if (arena_span.empty())
                        throw std::bad_alloc{};
                    RingBufAllocator alloc(arena_span);
                    flatbuffers::FlatBufferBuilder builder(arena_span.size(), &alloc, false, 8);
                    build_response(builder);
                    size_t size = builder.GetSize();
                    size_t prefix = static_cast<size_t>(
                        builder.GetBufferPointer() -
                        reinterpret_cast<const uint8_t *>(body_span.data()));
                    if (res->commit_at(prefix, size, MsgType::RSP_RPC_FLAT))
                        return true; // 发布 + 通知已由 commit_at 完成
                }
                catch (const std::bad_alloc &)
                {
                    // 上界估小或预留区不足：res 析构时 abort，回退堆 builder
                }
            }
        }

        LCZ_SHM_PROFILE_ADD(fallbacks, 1);
        flatbuffers::FlatBufferBuilder builder(256);
        build_response(builder);
        std::string body(reinterpret_cast<const char *>(builder.GetBufferPointer()),
                         builder.GetSize());
        return flat_write_body(channel, false, body, MsgType::RSP_RPC_FLAT, wait_ms);
    }

    // FlatHandler 的响应写口：只保存 view，send() 时才构建并发布。
    // 生命周期：handler 返回前必须 send()；set_* 传入的内存在 send() 前有效，
    // 通常是 ring 视图或 handler 自己的栈/临时对象。
    class FlatResponseWriter
    {
    public:
        FlatResponseWriter(ShmChannel &channel, bool direct_write,
                           int wait_ms = SHM_RESPONSE_WAIT_MS)
            : _channel(channel), _direct_write(direct_write), _wait_ms(wait_ms) {}

        void set_id(std::string_view id) { _id = id; }
        void set_rcode(int rcode) { _rcode = rcode; }
        void set_result(std::span<const uint8_t> bytes) { _result = bytes; }

        // 只发送一次：重复调用返回 false。返回值是发布结果，sent() 表示"已尝试"。
        bool send()
        {
            if (_sent)
                return false;
            _sent = true;
            _ok = flat_send_response(_channel, _direct_write, _wait_ms, _id, _rcode, _result);
            return _ok;
        }

        bool sent() const { return _sent; }
        bool ok() const { return _ok; }

    private:
        ShmChannel &_channel;
        bool _direct_write;
        int _wait_ms;
        std::string_view _id;
        int _rcode = static_cast<int>(RespCode::SUCCESS);
        std::span<const uint8_t> _result;
        bool _sent = false;
        bool _ok = false;
    };

    class ShmServerZc : public BaseServer
    {
    public:
        using FlatHandler = std::function<void(const fb::RpcRequest &req,
                                               FlatResponseWriter &resp)>;

        // 设置后，所有 REQ_RPC_FLAT 请求走此回调：请求视图在 handler 返回前有效，
        // handler 必须同步消费并调用 resp.send()；未 send 视为失败，服务端回
        // INTERNAL_ERROR 空响应。必须在 start() 之前设置。
        void setFlatHandler(FlatHandler handler) { _flat_handler = std::move(handler); }

    public:
        ShmServerZc(const std::string &notify_path = "lcz_shm_zc_notify",
                    const std::string &shm_prefix = "lcz_shm_zc",
                    size_t req_size = SHM_DEFAULT_BUF_SIZE,
                    size_t resp_size = SHM_DEFAULT_BUF_SIZE,
                    int max_clients = 64,
                    int worker_threads = 4)
            : _notify_path(notify_path), _shm_prefix(shm_prefix),
              _req_size(req_size), _resp_size(resp_size),
              _max_clients(max_clients), _worker_count(worker_threads),
              _direct_write(!flat_direct_write_disabled()) {}

        void start() override
        {
            _listen_fd = socket(AF_UNIX, SOCK_STREAM, 0);
            const int listen_fd = _listen_fd.load();
            if (listen_fd < 0)
            {
                LCZ_ERROR("[ShmServerZc] socket failed");
                return;
            }
            struct timeval tv = {0, 500000};
            setsockopt(listen_fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
            struct sockaddr_un addr = {};
            addr.sun_family = AF_UNIX;
            strncpy(addr.sun_path, _notify_path.c_str(), sizeof(addr.sun_path) - 1);
            unlink(_notify_path.c_str());
            if (bind(listen_fd, (struct sockaddr *)&addr, sizeof(addr)) < 0 || listen(listen_fd, _max_clients) < 0)
            {
                LCZ_ERROR("[ShmServerZc] bind/listen failed");
                close_listen_fd(false);
                return;
            }

            _running = true;
            for (int i = 0; i < _worker_count; ++i)
            {
                auto w = std::make_unique<Worker>();
                w->epfd = epoll_create1(0);
                pipe(w->wake_pipe);
                fcntl(w->wake_pipe[0], F_SETFL, O_NONBLOCK);
                struct epoll_event ev;
                ev.events = EPOLLIN;
                ev.data.fd = w->wake_pipe[0];
                epoll_ctl(w->epfd, EPOLL_CTL_ADD, w->wake_pipe[0], &ev);
                _workers.push_back(std::move(w));
            }
            for (int i = 0; i < _worker_count; ++i)
            {
                _workers[i]->thread = std::jthread([this, i](std::stop_token token)
                                                   { workerLoop(token, i); });
            }

            LCZ_INFO("[ShmServerZc] listening on %s, workers=%d", _notify_path.c_str(), _worker_count);

            int round_robin = 0;
            while (_running)
            {
                int conn_fd = accept(listen_fd, nullptr, nullptr);
                if (conn_fd < 0)
                {
                    if (!_running)
                        break;
                    continue;
                }
                // max_clients 是并发会话上限：槽位在会话回收后才释放，编号可复用
                const int slot = acquire_slot();
                if (slot < 0)
                {
                    LCZ_ERROR("[ShmServerZc] concurrent sessions reached (%d), rejecting", _max_clients);
                    close(conn_fd);
                    continue;
                }

                std::string shm_name = _shm_prefix + "_" + std::to_string(slot);
                auto entry = std::make_shared<ClientEntry>();
                entry->slot = slot;
                if (!entry->channel.create(shm_name, _req_size, _resp_size))
                {
                    LCZ_ERROR("[ShmServerZc] create %s failed", shm_name.c_str());
                    close(conn_fd);
                    release_slot(slot);
                    continue;
                }
                int req_fd = -1, resp_fd = -1;
                if (!ShmChannel::handshake_server(conn_fd, req_fd, resp_fd, shm_name))
                {
                    LCZ_ERROR("[ShmServerZc] handshake %s failed", shm_name.c_str());
                    entry->channel.destroy();
                    close(conn_fd);
                    release_slot(slot);
                    continue;
                }
                // conn_fd 不关闭：它是会话存活通道，worker 的 epoll 监听 EPOLLHUP，
                // 客户端退出/关闭 socket 时回收本会话的段与全部 fd（见 reclaim_client）
                entry->peer_fd = conn_fd;
                entry->channel.set_peer_fd(conn_fd);
                entry->channel.set_req_notify_fd(req_fd);
                entry->channel.set_resp_notify_fd(resp_fd);

                auto conn = std::make_shared<ShmConnection>();
                conn->setName("shm_server_zc_" + std::to_string(slot));
                conn->setSender([weak_entry = std::weak_ptr<ClientEntry>(entry),
                                 direct_write = _direct_write](const BaseMessage::ptr &msg)
                                {
                auto entry = weak_entry.lock();
                if (!entry) return false; // 连接已销毁，通道句柄失效，丢弃响应
                // 与 reclaim_client 互斥：段被 munmap 后不能再有任何线程写 ring
                std::shared_lock<std::shared_mutex> life(entry->life_mtx);
                if (entry->state.load() != ClientState::kActive) return false;
                auto resp = std::dynamic_pointer_cast<RpcResponse>(msg);
                if (!resp) return false;
                std::string result_json;
                JSON::serialize(resp->result(), result_json);
                if (!flat_send_response(
                        entry->channel, direct_write, SHM_RESPONSE_WAIT_MS,
                        resp->rid(), static_cast<int>(resp->rcode()),
                        std::span<const uint8_t>(
                            reinterpret_cast<const uint8_t *>(result_json.data()),
                            result_json.size())))
                {
                    LCZ_ERROR("[ShmServerZc] response send failed, response dropped, id=%s",
                              msg->rid().c_str());
                    return false;
                }
                // 发布成功后已通知一次，调用方不再补 notify
                return true; });
                entry->conn = conn;
                entry->state.store(ClientState::kActive);
                if (_cb_connection)
                    _cb_connection(conn);

                int wid = round_robin++ % _worker_count;
                auto &w = _workers[wid];
                {
                    std::lock_guard<std::mutex> lk(w->mtx);
                    w->clients[req_fd] = entry;
                    w->peers[conn_fd] = entry;
                }
                ssize_t __attribute__((unused)) wr = ::write(w->wake_pipe[1], &req_fd, sizeof(req_fd));
                LCZ_INFO("[ShmServerZc] client slot=%d -> worker %d, shm=%s", slot, wid, shm_name.c_str());
            }
            close_listen_fd(false);
            unlink(_notify_path.c_str());
            for (auto &w : _workers)
            {
                if (w->thread.joinable())
                    w->thread.join();
            }
        }

        void stop() override
        {
            _running = false;
            for (auto &w : _workers)
            {
                if (w->thread.joinable())
                    w->thread.request_stop();
            }
            // shutdown 唤醒阻塞在 accept() 的线程；exchange 保证只有一个线程 close
            close_listen_fd(true);
        }
        ~ShmServerZc()
        {
            stop();
            for (auto &w : _workers)
                close(w->wake_pipe[1]);
            for (auto &w : _workers)
                for (auto &[fd, e] : w->clients)
                    e->channel.destroy();
        }

    private:
        enum class ClientState
        {
            kConnecting, // 握手完成前
            kActive,     // 会话可用
            kDead        // 已被 worker 回收（段已 unlink、fd 已关闭）
        };

        struct ClientEntry
        {
            ShmChannel channel;
            ShmConnection::ptr conn;
            int slot = -1;    // max_clients 并发槽位，回收后归还
            int peer_fd = -1; // 会话存活通道（握手用的 AF_UNIX 连接）
            std::atomic<ClientState> state{ClientState::kConnecting};
            // 响应发送与回收互斥：段被 munmap 后不能再有线程写 ring。
            // 发送方持共享锁（多发送方仍由 ring 写锁串行化），回收持独占锁。
            std::shared_mutex life_mtx;
        };
        struct Worker
        {
            int epfd = -1, wake_pipe[2] = {-1, -1};
            std::jthread thread;
            std::mutex mtx;
            std::unordered_map<int, std::shared_ptr<ClientEntry>> clients; // req eventfd -> 会话
            std::unordered_map<int, std::shared_ptr<ClientEntry>> peers;   // 存活 socket -> 会话
        };

        // 并发槽位分配：编号复用，回收后归还；start() 与各 worker 共享
        int acquire_slot()
        {
            std::lock_guard<std::mutex> lk(_slot_mtx);
            if (!_free_slots.empty())
            {
                int s = _free_slots.back();
                _free_slots.pop_back();
                return s;
            }
            if (_next_slot >= _max_clients)
                return -1;
            return _next_slot++;
        }
        void release_slot(int slot)
        {
            std::lock_guard<std::mutex> lk(_slot_mtx);
            _free_slots.push_back(slot);
        }

        // stop() 与 start() 都可能关 listen fd：exchange 让 fd 只有一个关闭方
        void close_listen_fd(bool wake_accept)
        {
            int fd = _listen_fd.exchange(-1);
            if (fd < 0)
                return;
            if (wake_accept)
                shutdown(fd, SHUT_RDWR);
            close(fd);
        }

        void workerLoop(std::stop_token token, int id)
        {
            auto &w = _workers[id];
            const int MAX = 64;
            struct epoll_event events[MAX];
            // 通知只是唤醒提示，超时轮询也排空一次，避免丢失通知后请求永久挂起
            auto drain_requests = [&](const std::shared_ptr<ClientEntry> &entry)
            {
                while (auto lease = entry->channel.try_read_request_view())
                {
                    if (lease->type() == MsgType::REQ_RPC_FLAT && _flat_handler)
                    {
                        // 专用零拷贝路径：请求视图直接交给业务，不构造 RpcRequest、
                        // 不做 JSON 反序列化；响应由 handler 通过 writer 发布。
                        ShmZcReader reader(lease->body());
                        auto *req = reader.as<fb::RpcRequest>();
                        if (req)
                        {
                            const std::string_view id = ShmZcReader::strview(req->id());
                            FlatResponseWriter writer(entry->channel, _direct_write);
                            writer.set_id(id);
                            try
                            {
                                _flat_handler(*req, writer);
                            }
                            catch (const std::exception &e)
                            {
                                LCZ_ERROR("[ShmServerZc] flat handler threw: %s", e.what());
                            }
                            catch (...)
                            {
                                LCZ_ERROR("[ShmServerZc] flat handler threw an unknown exception");
                            }
                            if (!writer.sent())
                            {
                                // 业务没有回复：回一个可归因的错误响应，避免客户端永久等待
                                writer.set_rcode(static_cast<int>(RespCode::INTERNAL_ERROR));
                                writer.set_result({});
                                if (!writer.send())
                                    LCZ_ERROR("[ShmServerZc] flat error response dropped, id=%.*s",
                                              static_cast<int>(id.size()), id.data());
                            }
                        }
                        // handler 已同步消费完视图，解 pin 再处理下一帧
                        lease->release();
                        continue;
                    }

                    BaseMessage::ptr bm;
                    if (lease->type() == MsgType::REQ_RPC_FLAT)
                    {
                        // FlatBuffers 直接映射 ring，不拷贝 body
                        ShmZcReader reader(lease->body());
                        auto *req = reader.as<fb::RpcRequest>();
                        if (req)
                        {
                            auto json_req = MessageFactory::create<RpcRequest>();
                            json_req->setId(ShmZcReader::strval(req->id()));
                            json_req->setMethod(ShmZcReader::strval(req->method()));
                            json_req->setTraceId(ShmZcReader::strval(req->trace_id()));
                            json_req->setSpanId(ShmZcReader::strval(req->span_id()));
                            json_req->setMsgType(MsgType::REQ_RPC);
                            if (req->params() && req->params()->size() > 0)
                            {
                                std::string ps(reinterpret_cast<const char *>(req->params()->data()),
                                               req->params()->size());
                                Json::Value pv;
                                if (JSON::deserialize(ps, pv))
                                    json_req->setParams(pv);
                            }
                            bm = json_req;
                        }
                    }
                    // 视图里的字段已拷进消息对象，派发前解 pin，不跨回调占用 ring
                    lease->release();
                    if (bm && _cb_message)
                        _cb_message(entry->conn, bm);
                }
            };

            // 会话回收：只由所属 worker 线程调用（其他线程不碰该 entry 的 epoll 注册）。
            // 顺序：注销 epoll → 从两张表移除 → 标记死亡 → 关 fd/unlink 段 → 归还槽位。
            auto reclaim_client = [&](const std::shared_ptr<ClientEntry> &entry)
            {
                const int req_fd = entry->channel.req_notify_fd();
                const int peer_fd = entry->peer_fd;
                // epoll 先摘除，避免 fd 号被复用后旧事件落到新会话上
                if (peer_fd >= 0)
                    epoll_ctl(w->epfd, EPOLL_CTL_DEL, peer_fd, nullptr);
                if (req_fd >= 0)
                    epoll_ctl(w->epfd, EPOLL_CTL_DEL, req_fd, nullptr);
                {
                    std::lock_guard<std::mutex> lk(w->mtx);
                    auto pit = w->peers.find(peer_fd);
                    if (pit == w->peers.end() || pit->second != entry)
                        return; // 已回收，或 fd 号已复用给别的会话
                    w->peers.erase(pit);
                    auto cit = w->clients.find(req_fd);
                    if (cit != w->clients.end() && cit->second == entry)
                        w->clients.erase(cit);
                }
                {
                    // 独占锁：等在途响应写完，再把段 munmap/unlink
                    std::unique_lock<std::shared_mutex> life(entry->life_mtx);
                    entry->state.store(ClientState::kDead);
                    if (entry->conn)
                        entry->conn->markDead();
                    entry->channel.destroy();
                }
                release_slot(entry->slot);
                LCZ_INFO("[ShmServerZc] session reclaimed, slot=%d", entry->slot);
            };

            while (!token.stop_requested())
            {
                int n = epoll_wait(w->epfd, events, MAX, 500);
                if (n < 0)
                    break;

                if (n == 0)
                {
                    std::vector<std::shared_ptr<ClientEntry>> snapshot;
                    {
                        std::lock_guard<std::mutex> lk(w->mtx);
                        snapshot.reserve(w->clients.size());
                        for (auto &kv : w->clients)
                            snapshot.push_back(kv.second);
                    }
                    for (auto &entry : snapshot)
                    {
                        if (entry->state.load() == ClientState::kDead)
                            continue;
                        drain_requests(entry);
                    }
                    continue;
                }

                for (int i = 0; i < n; ++i)
                {
                    int fd = events[i].data.fd;
                    if (fd == w->wake_pipe[0])
                    {
                        int new_fd;
                        while (::read(w->wake_pipe[0], &new_fd, sizeof(new_fd)) > 0)
                        {
                            std::shared_ptr<ClientEntry> entry;
                            {
                                std::lock_guard<std::mutex> lk(w->mtx);
                                auto it = w->clients.find(new_fd);
                                if (it != w->clients.end())
                                    entry = it->second;
                            }
                            if (!entry)
                                continue;
                            struct epoll_event ev;
                            ev.events = EPOLLIN;
                            ev.data.fd = new_fd;
                            epoll_ctl(w->epfd, EPOLL_CTL_ADD, new_fd, &ev);
                            // 会话存活通道：客户端退出（进程死亡/关闭 socket）时
                            // 这里报 EPOLLHUP/EPOLLIN(EOF)
                            struct epoll_event pev;
                            pev.events = EPOLLIN | EPOLLRDHUP;
                            pev.data.fd = entry->peer_fd;
                            epoll_ctl(w->epfd, EPOLL_CTL_ADD, entry->peer_fd, &pev);
                        }
                    }
                    else
                    {
                        bool is_peer = false;
                        std::shared_ptr<ClientEntry> peer_entry;
                        {
                            std::lock_guard<std::mutex> lk(w->mtx);
                            auto pit = w->peers.find(fd);
                            if (pit != w->peers.end())
                            {
                                is_peer = true;
                                peer_entry = pit->second;
                            }
                        }
                        if (is_peer)
                        {
                            // fd 号可能已被复用：recv 复核，仍存活的新连接（EAGAIN）不回收
                            if (ShmChannel::peer_socket_closed(fd))
                                reclaim_client(peer_entry);
                            continue;
                        }
                        auto entry = [&]() -> std::shared_ptr<ClientEntry>
                        {
                            std::lock_guard<std::mutex> lk(w->mtx);
                            auto it = w->clients.find(fd);
                            return it != w->clients.end() ? it->second : nullptr;
                        }();
                        if (!entry || entry->state.load() == ClientState::kDead)
                            continue;
                        uint64_t val;
                        (void)::read(fd, &val, sizeof(val));
                        drain_requests(entry);
                    }
                }
            }
            close(w->epfd);
        }

        std::string _notify_path, _shm_prefix;
        size_t _req_size, _resp_size;
        int _max_clients, _worker_count;
        bool _direct_write = true; // LCZ_SHM_DISABLE_DIRECT_WRITE=1 时强制走堆 builder 回退
        FlatHandler _flat_handler; // 设置后 REQ_RPC_FLAT 走专用零拷贝路径（start 前设置）
        std::atomic<int> _listen_fd{-1};
        std::atomic<bool> _running{false};
        std::vector<std::unique_ptr<Worker>> _workers;
        // 并发槽位表（见 acquire_slot）：保护 _next_slot / _free_slots
        std::mutex _slot_mtx;
        std::vector<int> _free_slots;
        int _next_slot = 0;
    };

} // namespace lcz_rpc
