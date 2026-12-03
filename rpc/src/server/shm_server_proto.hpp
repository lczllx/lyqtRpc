#pragma once
// shm_server_proto.hpp — SHM + Protobuf 零拷贝 Server（dlmuduo EventLoopThread 线程池）
// 写端: reserve → SerializeToArray 直接进 ring buffer（零拷贝）
// 读端: read_request_view → ParseFromArray 直接从 ring 解析（不拷贝 body）
// 线程池: EventLoopThread + Channel 包装 req_fd

#include "general/abstract.hpp"
#include "general/shm_channel.hpp"
#include "general/shm_connection.hpp"
#include "general/message.hpp"
#include "general/log_system/lcz_log.h"
#include "EventLoop.hpp"
#include "LoopThread.hpp"
#include "Channel.hpp"
#include <sys/socket.h>
#include <sys/un.h>
#include <sys/time.h>
#include <unistd.h>
#include <atomic>
#include <memory>
#include <unordered_map>
#include <mutex>
#include <shared_mutex>
#include <span>
#include <vector>

namespace lcz_rpc
{

    class ShmServerProto : public BaseServer
    {
    public:
        ShmServerProto(const std::string &notify_path = "lcz_shm_proto_notify",
                       const std::string &shm_prefix = "lcz_shm_proto",
                       size_t req_size = SHM_DEFAULT_BUF_SIZE,
                       size_t resp_size = SHM_DEFAULT_BUF_SIZE,
                       int max_clients = 64,
                       int worker_threads = 4)
            : _notify_path(notify_path), _shm_prefix(shm_prefix),
              _req_size(req_size), _resp_size(resp_size),
              _max_clients(max_clients), _worker_count(worker_threads) {}

        void start() override
        {
            _listen_fd = socket(AF_UNIX, SOCK_STREAM, 0);
            const int listen_fd = _listen_fd.load();
            if (listen_fd < 0)
            {
                LCZ_ERROR("[ShmServerProto] socket failed");
                return;
            }
            // accept 超时 500ms：bind 之后再设，避免干扰 socket 创建
            struct timeval tv = {0, 500000};
            setsockopt(listen_fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
            struct sockaddr_un addr = {};
            addr.sun_family = AF_UNIX;
            strncpy(addr.sun_path, _notify_path.c_str(), sizeof(addr.sun_path) - 1);
            unlink(_notify_path.c_str());
            if (bind(listen_fd, (struct sockaddr *)&addr, sizeof(addr)) < 0 || listen(listen_fd, _max_clients) < 0)
            {
                LCZ_ERROR("[ShmServerProto] bind/listen failed");
                close_listen_fd(false);
                return;
            }

            // dlmuduo EventLoop 线程池（每个 worker 一个 EventLoopThread）
            for (int i = 0; i < _worker_count; ++i)
            {
                auto t = std::make_unique<EventLoopThread>();
                EventLoop *loop = t->startLoop();
                _workers.push_back({std::move(t), loop});
            }

            // 通知只是唤醒提示，事实是 ring 里的数据：每 500ms 兜底排空一次，
            // 避免 eventfd 通知丢失/失败后请求永久挂起（与 ShmServer/ShmServerZc 一致）。
            for (int i = 0; i < _worker_count; ++i)
            {
                _workers[i].loop->runEvery(0.5, [this, i]()
                                           {
                    std::vector<std::shared_ptr<ClientEntry>> snapshot;
                    {
                        std::lock_guard<std::mutex> lk(_mtx);
                        for (auto &e : _clients)
                            if (e->worker_id == i)
                                snapshot.push_back(e);
                    }
                    for (auto &e : snapshot)
                    {
                        if (e->state.load() == ClientState::kDead)
                            continue;
                        drain_requests(e);
                    } });
            }

            _running = true;
            LCZ_INFO("[ShmServerProto] listening on %s, workers=%d", _notify_path.c_str(), _worker_count);

            // accept + 分发给 worker EventLoop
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
                    LCZ_ERROR("[ShmServerProto] concurrent sessions reached (%d), rejecting", _max_clients);
                    close(conn_fd);
                    continue;
                }

                std::string shm_name = _shm_prefix + "_" + std::to_string(slot);
                auto entry = std::make_shared<ClientEntry>();
                entry->slot = slot;
                if (!entry->channel.create(shm_name, _req_size, _resp_size))
                {
                    LCZ_ERROR("[ShmServerProto] create %s failed", shm_name.c_str());
                    close(conn_fd);
                    release_slot(slot);
                    continue;
                }
                int req_fd = -1, resp_fd = -1;
                if (!ShmChannel::handshake_server(conn_fd, req_fd, resp_fd, shm_name))
                {
                    LCZ_ERROR("[ShmServerProto] handshake %s failed", shm_name.c_str());
                    entry->channel.destroy();
                    close(conn_fd);
                    release_slot(slot);
                    continue;
                }
                // conn_fd 不关闭：它是会话存活通道，worker EventLoop 监听可读/HUP，
                // 客户端退出/关闭 socket 时回收本会话的段与全部 fd（见 reclaim_client）
                entry->peer_fd = conn_fd;
                entry->channel.set_peer_fd(conn_fd);
                entry->channel.set_req_notify_fd(req_fd);
                entry->channel.set_resp_notify_fd(resp_fd);

                auto conn = std::make_shared<ShmConnection>();
                conn->setName("shm_server_proto_" + std::to_string(slot));
                conn->setSender([weak_entry = std::weak_ptr<ClientEntry>(entry)](const BaseMessage::ptr &msg)
                                {
                auto entry = weak_entry.lock();
                if (!entry) return false; // 连接已销毁，通道句柄失效，丢弃响应
                // 与 reclaim_client 互斥：段被 munmap 后不能再有任何线程写 ring
                std::shared_lock<std::shared_mutex> life(entry->life_mtx);
                if (entry->state.load() != ClientState::kActive) return false;
                auto resp = std::dynamic_pointer_cast<ProtoRpcResponse>(msg);
                if (!resp) return false;
                auto res = entry->channel.reserve_response(resp->byteSize());
                const size_t body_len = resp->byteSize();
                if (!res || !resp->serializeToArray(res->body()) ||
                    !res->commit(body_len, MsgType::RSP_RPC_PROTO))
                {
                    LCZ_ERROR("[ShmServerProto] response write failed, response dropped, id=%s", msg->rid().c_str());
                    return false;
                }
                // commit 发布成功后已通知一次，调用方不再补 notify
                return true; });
                entry->conn = conn;
                entry->state.store(ClientState::kActive);
                if (_cb_connection)
                    _cb_connection(conn);

                // dlmuduo Channel 包装 req_fd，注册到 worker EventLoop
                int wid = round_robin++ % _worker_count;
                auto *workerLoop = _workers[wid].loop;
                entry->worker_id = wid;
                auto ch = std::make_unique<Channel>(workerLoop, req_fd);
                ch->SetReadCallback([this, entry, req_fd]()
                                    {
                if (entry->state.load() != ClientState::kActive)
                    return;
                uint64_t val; (void)::read(req_fd, &val, sizeof(val));
                drain_requests(entry); });
                auto *ch_raw = ch.get();
                workerLoop->RunInLoop([ch_raw]()
                                      { ch_raw->EnableRead(); });

                // 会话存活通道：客户端从不在这条连接上写数据，任何事件都意味着对端
                // 退出（EOF/HUP/错误）；回收在 loop 任务里执行，不在 Channel 回调栈内
                // 析构 Channel（Connection::Release 的同一教训）。
                auto peer_ch = std::make_unique<Channel>(workerLoop, conn_fd);
                auto on_peer_event = [this, workerLoop, entry, conn_fd]()
                {
                    (void)ShmChannel::peer_socket_closed(conn_fd); // 排空意外数据
                    schedule_reclaim(workerLoop, entry);
                };
                peer_ch->SetReadCallback(on_peer_event);
                peer_ch->SetCloseCallback(on_peer_event);
                peer_ch->SetErrorCallback(on_peer_event);
                auto *peer_raw = peer_ch.get();
                workerLoop->RunInLoop([peer_raw]()
                                      { peer_raw->EnableRead(); });

                {
                    std::lock_guard<std::mutex> lk(_mtx);
                    _clients.push_back(entry);
                    _channels.push_back({workerLoop, std::move(ch)});
                    _channels.push_back({workerLoop, std::move(peer_ch)});
                }
                LCZ_INFO("[ShmServerProto] client slot=%d -> worker %d, shm=%s",
                         slot, wid, shm_name.c_str());
            }

            close_listen_fd(false);
            unlink(_notify_path.c_str());
        }

        void stop() override
        {
            _running = false;
            close_listen_fd(true); // shutdown 唤醒阻塞在 accept() 的线程
            if (_workers.empty() || !_workers.front().thread)
                return; // worker 未启动或已经停过

            // 先让每个 worker 在自己的 loop 线程里摘除并销毁 Channel，再 quit/join：
            // Channel 析构依赖 loop 仍存活，且 500ms 兜底定时器不能在成员析构后访问 _clients。
            for (auto &w : _workers)
            {
                if (!w.thread)
                    continue;
                EventLoop *loop = w.loop;
                loop->RunInLoop([this, loop]()
                                {
                    std::lock_guard<std::mutex> lk(_mtx);
                    for (auto it = _channels.begin(); it != _channels.end();)
                    {
                        if (it->loop == loop)
                        {
                            it->ch->DisableAll();
                            it->ch->Remove();
                            it = _channels.erase(it);
                        }
                        else
                        {
                            ++it;
                        }
                    } });
                // 不在这里单独 quit()：上面 runInLoop 的唤醒已经能让 loop 处理清理，
                // 退出交给 ~EventLoopThread 在锁内完成，调用方不再和 ~EventLoop 竞争。
                w.thread.reset(); // join：返回后 w.loop 指向已销毁的 EventLoop
                w.loop = nullptr;
            }
        }
        ~ShmServerProto()
        {
            stop();
            std::lock_guard<std::mutex> lk(_mtx);
            _clients.clear();
        }

    private:
        enum class ClientState
        {
            kConnecting, // 握手完成前
            kActive,     // 会话可用
            kDead        // 已判定回收（段可能还未 unlink，等 loop 任务执行）
        };

        struct ClientEntry
        {
            ShmChannel channel;
            ShmConnection::ptr conn;
            int worker_id = -1;
            int slot = -1;    // max_clients 并发槽位，回收后归还
            int peer_fd = -1; // 会话存活通道（握手用的 AF_UNIX 连接）
            std::atomic<ClientState> state{ClientState::kConnecting};
            // 响应发送与回收互斥：段被 munmap 后不能再有线程写 ring
            std::shared_mutex life_mtx;
        };

        // 并发槽位分配：编号复用，回收后归还；accept 线程与各 EventLoop 共享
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

        // Channel 回调栈内不能析构 Channel：先置死（发送方立刻停写），
        // 把摘除/销毁投递给所属 loop，在回调返回后执行。
        void schedule_reclaim(EventLoop *loop, const std::shared_ptr<ClientEntry> &entry)
        {
            ClientState expected = ClientState::kActive;
            if (!entry->state.compare_exchange_strong(expected, ClientState::kDead))
                return; // 已判定回收（读/关闭/错误回调可能先后到达）
            if (entry->conn)
                entry->conn->markDead();
            loop->TasksInLoop([this, loop, entry]()
                              { reclaim_client(loop, entry); });
        }

        // 只在该会话所属 loop 线程执行：摘除并销毁 req/peer 两个 Channel，
        // 关 eventfd / unlink 段 / 归还槽位
        void reclaim_client(EventLoop *loop, const std::shared_ptr<ClientEntry> &entry)
        {
            const int req_fd = entry->channel.req_notify_fd();
            const int peer_fd = entry->peer_fd;
            std::vector<std::unique_ptr<Channel>> removed;
            {
                std::lock_guard<std::mutex> lk(_mtx);
                for (auto it = _channels.begin(); it != _channels.end();)
                {
                    if (it->loop == loop && (it->ch->Fd() == req_fd || it->ch->Fd() == peer_fd))
                    {
                        it->ch->DisableAll();
                        it->ch->Remove();
                        removed.push_back(std::move(it->ch));
                        it = _channels.erase(it);
                    }
                    else
                    {
                        ++it;
                    }
                }
                for (auto it = _clients.begin(); it != _clients.end(); ++it)
                {
                    if (*it == entry)
                    {
                        _clients.erase(it);
                        break;
                    }
                }
            }
            removed.clear(); // Channel 析构（loop 线程、非回调栈内）
            {
                // 独占锁：等在途响应写完，再把段 munmap/unlink
                std::unique_lock<std::shared_mutex> life(entry->life_mtx);
                entry->channel.destroy();
            }
            release_slot(entry->slot);
            LCZ_INFO("[ShmServerProto] session reclaimed, slot=%d", entry->slot);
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

        // 事件路径和 500ms 兜底路径共用：只由该 client 所属 worker 线程调用
        void drain_requests(const std::shared_ptr<ClientEntry> &entry)
        {
            while (auto lease = entry->channel.try_read_request_view())
            {
                auto msg = MessageFactory::create(lease->type());
                // protobuf 的 ParseFromArray 已把字段拷进消息对象，解析完即可解 pin
                bool ok = msg && msg->unserialize(lease->body_view());
                if (ok)
                    msg->setMsgType(lease->type());
                lease->release();
                if (ok && _cb_message)
                    _cb_message(entry->conn, msg);
            }
        }

        std::string _notify_path, _shm_prefix;
        size_t _req_size, _resp_size;
        int _max_clients, _worker_count;
        std::atomic<int> _listen_fd{-1};
        std::atomic<bool> _running{false};

        struct Worker
        {
            std::unique_ptr<EventLoopThread> thread;
            EventLoop *loop;
        };
        std::vector<Worker> _workers;
        std::mutex _mtx;
        std::vector<std::shared_ptr<ClientEntry>> _clients;
        // 并发槽位表（见 acquire_slot）：保护 _next_slot / _free_slots
        std::mutex _slot_mtx;
        std::vector<int> _free_slots;
        int _next_slot = 0;
        // dlmuduo 的 Channel 不提供 ownerLoop()，这里显式记下所属 loop，供 stop() 按 loop 摘除
        struct ChannelEntry
        {
            EventLoop *loop;
            std::unique_ptr<Channel> ch;
        };
        std::vector<ChannelEntry> _channels;
    };

} // namespace lcz_rpc
