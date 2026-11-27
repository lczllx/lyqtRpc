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
#include <thread>
#include <stop_token>
#include <vector>
#include <unordered_map>
#include <mutex>

namespace lcz_rpc
{

    class ShmServerZc : public BaseServer
    {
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

            int next_id = 0, round_robin = 0;
            while (_running)
            {
                int conn_fd = accept(listen_fd, nullptr, nullptr);
                if (conn_fd < 0)
                {
                    if (!_running)
                        break;
                    continue;
                }
                if (next_id >= _max_clients)
                {
                    close(conn_fd);
                    continue;
                }

                std::string shm_name = _shm_prefix + "_" + std::to_string(next_id++);
                auto entry = std::make_shared<ClientEntry>();
                if (!entry->channel.create(shm_name, _req_size, _resp_size))
                {
                    close(conn_fd);
                    continue;
                }
                int req_fd = -1, resp_fd = -1;
                if (!ShmChannel::handshake_server(conn_fd, req_fd, resp_fd, shm_name))
                {
                    entry->channel.destroy();
                    close(conn_fd);
                    continue;
                }
                close(conn_fd);
                entry->channel.set_req_notify_fd(req_fd);
                entry->channel.set_resp_notify_fd(resp_fd);

                auto conn = std::make_shared<ShmConnection>();
                conn->setName("shm_server_zc_" + std::to_string(next_id - 1));
                conn->setSender([weak_entry = std::weak_ptr<ClientEntry>(entry),
                                 direct_write = _direct_write](const BaseMessage::ptr &msg)
                                {
                auto entry = weak_entry.lock();
                if (!entry) return false; // 连接已销毁，通道句柄失效，丢弃响应
                auto resp = std::dynamic_pointer_cast<RpcResponse>(msg);
                if (!resp) return false;
                std::string result_json;
                JSON::serialize(resp->result(), result_json);
                auto build_response = [&resp, &result_json](flatbuffers::FlatBufferBuilder &builder)
                {
                    auto id = builder.CreateString(resp->rid());
                    int rcode = static_cast<int>(resp->rcode());
                    auto rv = builder.CreateVector(
                        reinterpret_cast<const uint8_t*>(result_json.data()), result_json.size());
                    builder.Finish(fb::CreateRpcResponse(builder, id, rcode, rv));
                };

                // 4a 快路径：响应直接构建在响应 ring 的预留区内（0 拷贝），
                // 反向构建留下的 prefix 空隙由 commit_at 写成 PAD 帧。
                // 分配越界/prefix 非法时 abort 预留，回退到堆 builder + write_response。
                const size_t bound = flat_response_bound(resp->rid().size(), result_json.size());
                if (direct_write && bound + 16 + 8 <= entry->channel.resp_capacity())
                {
                    auto res = entry->channel.reserve_response(bound + 16, SHM_RESPONSE_WAIT_MS);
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

                flatbuffers::FlatBufferBuilder builder(256);
                build_response(builder);
                std::string body(reinterpret_cast<const char*>(builder.GetBufferPointer()),
                                 builder.GetSize());
                if (!entry->channel.write_response(body, MsgType::RSP_RPC_FLAT))
                {
                    LCZ_ERROR("[ShmServerZc] write_response failed, response dropped, id=%s", msg->rid().c_str());
                    return false;
                }
                // write_response 发布成功后已通知一次，调用方不再补 notify
                return true; });
                entry->conn = conn;
                if (_cb_connection)
                    _cb_connection(conn);

                int wid = round_robin++ % _worker_count;
                auto &w = _workers[wid];
                {
                    std::lock_guard<std::mutex> lk(w->mtx);
                    w->clients[req_fd] = entry;
                }
                ssize_t __attribute__((unused)) wr = ::write(w->wake_pipe[1], &req_fd, sizeof(req_fd));
                LCZ_INFO("[ShmServerZc] client %d -> worker %d, shm=%s", next_id - 1, wid, shm_name.c_str());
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
        struct ClientEntry
        {
            ShmChannel channel;
            ShmConnection::ptr conn;
        };
        struct Worker
        {
            int epfd = -1, wake_pipe[2] = {-1, -1};
            std::jthread thread;
            std::mutex mtx;
            std::unordered_map<int, std::shared_ptr<ClientEntry>> clients;
        };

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
                        drain_requests(entry);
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
                            struct epoll_event ev;
                            ev.events = EPOLLIN;
                            ev.data.fd = new_fd;
                            epoll_ctl(w->epfd, EPOLL_CTL_ADD, new_fd, &ev);
                        }
                    }
                    else
                    {
                        auto entry = [&]() -> std::shared_ptr<ClientEntry>
                        {
                            std::lock_guard<std::mutex> lk(w->mtx);
                            auto it = w->clients.find(fd);
                            return it != w->clients.end() ? it->second : nullptr;
                        }();
                        if (!entry)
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
        std::atomic<int> _listen_fd{-1};
        std::atomic<bool> _running{false};
        std::vector<std::unique_ptr<Worker>> _workers;
    };

} // namespace lcz_rpc
