#pragma once
// shm_server.hpp — SHM Server，worker 线程池（每 worker 独立 epoll）
// start() 流程：
//   1. bind + listen Unix socket
//   2. 启动 N 个 worker 线程，每个独立 epoll 循环
//   3. 主线程 accept → handshake → round-robin 分配给 worker
//   4. worker 通过 pipe 收到新客户端 req_fd → 加入 epoll → read_request → 派发

#include "general/abstract.hpp"
#include "general/shm_channel.hpp"
#include "general/shm_connection.hpp"
#include "general/message.hpp"
#include "general/log_system/lcz_log.h"
#include <sys/epoll.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <sys/time.h>
#include <unistd.h>
#include <atomic>
#include <thread>
#include <stop_token>
#include <vector>
#include <unordered_map>
#include <mutex>
#include <shared_mutex>

namespace lcz_rpc
{

    class ShmServer : public BaseServer
    {
    public:
        ShmServer(const std::string &notify_path = "lcz_shm_notify",
                  const std::string &shm_prefix = "lcz_shm",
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
                LCZ_ERROR("[ShmServer] socket failed errno=%d", errno);
                return;
            }
            struct sockaddr_un addr = {};
            addr.sun_family = AF_UNIX;
            strncpy(addr.sun_path, _notify_path.c_str(), sizeof(addr.sun_path) - 1);
            unlink(_notify_path.c_str());
            if (bind(listen_fd, (struct sockaddr *)&addr, sizeof(addr)) < 0)
            {
                LCZ_ERROR("[ShmServer] bind %s failed errno=%d", _notify_path.c_str(), errno);
                close_listen_fd(false);
                return;
            }
            if (listen(listen_fd, _max_clients) < 0)
            {
                LCZ_ERROR("[ShmServer] listen failed errno=%d", errno);
                close_listen_fd(false);
                unlink(_notify_path.c_str());
                return;
            }
            // accept 超时 500ms：bind 之后再设，避免干扰 socket 创建
            struct timeval tv = {0, 500000};
            setsockopt(listen_fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

            // 2. 创建 worker（先加入 vector，再启动线程）
            _running = true;
            for (int i = 0; i < _worker_count; ++i)
            {
                auto w = std::make_unique<Worker>();
                w->epfd = epoll_create1(0);
                if (pipe(w->wake_pipe) < 0)
                {
                    LCZ_ERROR("[ShmServer] pipe failed for worker %d", i);
                    return;
                }
                // 读端非阻塞，防止 while(read)>0 死等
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

            LCZ_INFO("[ShmServer] listening on %s, workers=%d", _notify_path.c_str(), _worker_count);

            // 3. 主线程 accept 循环
            int round_robin = 0;
            while (_running)
            {
                int conn_fd = accept(listen_fd, nullptr, nullptr);
                if (conn_fd < 0)
                {
                    if (!_running)
                        break; // stop() 调了 close+_running=false
                    continue;  // SO_RCVTIMEO 超时，重试
                }

                // max_clients 是并发会话上限：槽位在会话回收后才释放，编号可复用
                const int slot = acquire_slot();
                if (slot < 0)
                {
                    LCZ_ERROR("[ShmServer] concurrent sessions reached (%d), rejecting", _max_clients);
                    close(conn_fd);
                    continue;
                }

                std::string shm_name = _shm_prefix + "_" + std::to_string(slot);
                auto entry = std::make_shared<ClientEntry>();
                entry->slot = slot;

                if (!entry->channel.create(shm_name, _req_size, _resp_size))
                {
                    LCZ_ERROR("[ShmServer] create %s failed", shm_name.c_str());
                    close(conn_fd);
                    release_slot(slot);
                    continue;
                }

                int req_fd = -1, resp_fd = -1;
                if (!ShmChannel::handshake_server(conn_fd, req_fd, resp_fd, shm_name))
                {
                    LCZ_ERROR("[ShmServer] handshake %s failed", shm_name.c_str());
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
                conn->setName("shm_server_" + std::to_string(slot));
                conn->setSender([weak_entry = std::weak_ptr<ClientEntry>(entry)](const BaseMessage::ptr &msg)
                                {
                auto entry = weak_entry.lock();
                if (!entry) return false; // 连接已销毁，通道句柄失效，丢弃响应
                // 与 reclaim_client 互斥：段被 munmap 后不能再有任何线程写 ring
                std::shared_lock<std::shared_mutex> life(entry->life_mtx);
                if (entry->state.load() != ClientState::kActive) return false;
                std::string body = msg->serialize();
                if (!entry->channel.write_response(body, msg->msgType()))
                {
                    // write_response 失败时不会通知：客户端等不到这条响应，只能等到超时
                    LCZ_ERROR("[ShmServer] write_response failed, response dropped, id=%s", msg->rid().c_str());
                    return false;
                }
                // write_response 发布成功后已通知一次，调用方不再补 notify
                return true; });
                entry->conn = conn;
                entry->state.store(ClientState::kActive);

                if (_cb_connection)
                    _cb_connection(conn);

                // 分配给 worker（round-robin）
                int wid = round_robin++ % _worker_count;
                auto &w = _workers[wid];
                {
                    std::lock_guard<std::mutex> lk(w->mtx);
                    w->clients[req_fd] = entry;
                    w->peers[conn_fd] = entry;
                }
                ssize_t __attribute__((unused)) wr = ::write(w->wake_pipe[1], &req_fd, sizeof(req_fd));

                LCZ_INFO("[ShmServer] client slot=%d -> worker %d, shm=%s req_fd=%d",
                         slot, wid, shm_name.c_str(), req_fd);
            }

            close_listen_fd(false);
            unlink(_notify_path.c_str());

            // 等待 worker 退出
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
        ~ShmServer()
        {
            stop();
            for (auto &w : _workers)
            {
                close(w->wake_pipe[1]);
            }
            for (auto &w : _workers)
            {
                for (auto &[fd, entry] : w->clients)
                {
                    entry->channel.destroy();
                }
            }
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
            // 响应发送与回收互斥：段被 munmap 后不能再有线程写 ring
            std::shared_mutex life_mtx;
        };

        struct Worker
        {
            int epfd = -1;
            int wake_pipe[2] = {-1, -1};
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

        void workerLoop(std::stop_token token, int worker_id)
        {
            auto &w = _workers[worker_id];
            const int MAX_EVENTS = 64;
            struct epoll_event events[MAX_EVENTS];
            std::string body;
            MsgType type;

            LCZ_INFO("[ShmServer] worker %d started, epfd=%d", worker_id, w->epfd);

            // 通知只是唤醒提示，真正的事实是 ring buffer 里的数据：
            // 事件路径和超时路径都走同一个排空逻辑。
            auto drain_requests = [&](const std::shared_ptr<ClientEntry> &entry)
            {
                while (entry->channel.read_request(body, type))
                {
                    auto msg = MessageFactory::create(type);
                    if (msg && msg->unserialize(body))
                    {
                        msg->setMsgType(type);
                        if (_cb_message)
                            _cb_message(entry->conn, msg);
                    }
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
                LCZ_INFO("[ShmServer] session reclaimed, slot=%d", entry->slot);
            };

            while (!token.stop_requested())
            {
                int n = epoll_wait(w->epfd, events, MAX_EVENTS, 500);
                if (n < 0)
                    break;

                if (n == 0)
                {
                    // 通知丢失/写失败时不能等下一次通知（可能永远不来）：
                    // 超时醒来的这一轮把已有请求排空，最多多 500ms 延迟。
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
                            LCZ_DEBUG("[ShmServer] worker %d added fd=%d peer=%d", worker_id, new_fd,
                                      entry->peer_fd);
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
                        ssize_t __attribute__((unused)) _rd = ::read(fd, &val, sizeof(val));

                        drain_requests(entry);
                    }
                }
            }
            close(w->epfd);
            LCZ_INFO("[ShmServer] worker %d stopped", worker_id);
        }

        std::string _notify_path;
        std::string _shm_prefix;
        size_t _req_size, _resp_size;
        int _max_clients;
        int _worker_count;
        std::atomic<int> _listen_fd{-1};
        std::atomic<bool> _running{false};

        std::vector<std::unique_ptr<Worker>> _workers;
        // 并发槽位表（见 acquire_slot）：保护 _next_slot / _free_slots
        std::mutex _slot_mtx;
        std::vector<int> _free_slots;
        int _next_slot = 0;
    };

} // namespace lcz_rpc
