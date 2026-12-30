#pragma once

/*对客户端的每一个请求进行管理
发送请求时：创建ReqDescribe并存入映射表
等待响应时：根据请求类型使用不同机制等待结果
收到响应时：通过onResponse查找对应的请求描述，执行相应处理
清理资源：处理完成后删除请求描述，防止内存泄漏
*/
#include "general/net.hpp"
#include "general/message.hpp"
#include "general/publicconfig.hpp"
#include "general/log_system/lcz_log.h"
#include "general/dispacher.hpp"
#include "general/metrics.hpp"
#include<future>
#include <vector>
#include<functional>
#include<chrono>
#include "general/publicconfig.hpp"

namespace lcz_rpc
{
    namespace client
    {
        // 请求管理器类：管理 RPC 请求的发送、响应匹配、超时处理
        class Requestor
        {
            public:
            using ptr=std::shared_ptr<Requestor>;
            using ReqCallback=std::function<void(const BaseMessage::ptr&)>;
            using AsyncResponse=std::future<BaseMessage::ptr>;
            // 请求描述结构体：记录请求类型、回调、promise、超时定时器等
            struct ReqDescribe
            {
                using ptr=std::shared_ptr<ReqDescribe>;
                ReqType reqtype;
                ReqCallback callback;
                std::promise<BaseMessage::ptr> response;
                BaseMessage::ptr request;
                BaseConnection::CancelTimer cancel_timer;
                std::weak_ptr<BaseConnection> connection;
            };
        private:
            const size_t _max_pending = 4096;
            static metrics::Gauge &pendingGauge()
            {
                static auto &g = METRICS_GAUGE("rpc_pending_requests", "Outstanding request IDs", {});
                return g;
            }
            static void recordTimeout()
            {
                static auto &c = METRICS_COUNTER("rpc_request_timeouts_total", "Expired requests", {});
                c.inc();
            }
            struct Pending
            {
                ~Pending()
                {
                    for (size_t i = 0; i < requests.size(); ++i) pendingGauge().dec();
                }
                std::mutex mutex;
                std::unordered_map<std::string, ReqDescribe::ptr> requests;
            };
            std::shared_ptr<Pending> _pending = std::make_shared<Pending>();

        public:
            Requestor() = default;
            explicit Requestor(size_t max_pending) : _max_pending(max_pending) {}
            Requestor(const Requestor &) = delete;
            Requestor &operator=(const Requestor &) = delete;
            // 处理服务端响应：根据消息 id 匹配请求，触发对应的 promise 或回调
            void onResponse(const BaseConnection::ptr& conn,BaseMessage::ptr& msg)
            {
                auto desc = take(_pending, msg->rid());
                if (!desc) {
                    static auto &late = METRICS_COUNTER("rpc_unmatched_responses_total", "Unknown or late responses", {});
                    late.inc();
                    return;
                }
                cancelTimer(desc);
                if (desc->reqtype == ReqType::ASYNC)
                    desc->response.set_value(msg);
                else if (desc->callback)
                    desc->callback(msg);
            }

            // 只处理当前连接的请求。响应或定时器已取走的描述不能再次完成。
            void onDisconnect(const BaseConnection::ptr& conn)
            {
                if (!conn) return;
                std::vector<ReqDescribe::ptr> affected;
                {
                    std::lock_guard<std::mutex> lock(_pending->mutex);
                    for (const auto &[id, desc] : _pending->requests)
                        if (desc->connection.lock() == conn) affected.push_back(desc);
                }
                for (auto &desc : affected)
                {
                    auto id = desc->request->rid();
                    if (!take(_pending, id, desc)) continue;
                    cancelTimer(desc);
                    completeError(desc, id, RespCode::CONNECTION_CLOSED);
                }
            }

            void onTimeout(const std::string& id)
            {
                expire(_pending, id);
            }

        private:
            static void expire(const std::shared_ptr<Pending>& pending, const std::string& id,
                               const ReqDescribe::ptr& expected = {})
            {
                auto desc = take(pending, id, expected);
                if (!desc) return;
                recordTimeout();
                completeError(desc, id, RespCode::TIMEOUT);
            }

            static void completeError(const ReqDescribe::ptr& desc, const std::string& id, RespCode code)
            {
                BaseMessage::ptr msg;
                if (dynamic_cast<ProtoRpcRequest*>(desc->request.get())) {
                    auto resp = MessageFactory::create<ProtoRpcResponse>();
                    resp->setId(id);
                    resp->setRcode(code);
                    msg = resp;
                } else {
                    auto resp = MessageFactory::create<RpcResponse>();
                    resp->setId(id);
                    resp->setRcode(code);
                    msg = resp;
                }
                if (desc->reqtype == ReqType::ASYNC)
                    desc->response.set_value(msg);
                else if (desc->callback)
                    desc->callback(msg);
            }

        public:
            void cancel(const std::string& id)
            {
                if (auto desc = take(_pending, id)) cancelTimer(desc);
            }

            size_t pendingCount()
            {
                std::lock_guard<std::mutex> lock(_pending->mutex);
                return _pending->requests.size();
            }
            // 异步发送：创建请求描述、设置超时定时器，通过 async_resp 返回 future 供调用方等待
            // err 输出发送阶段失败原因（send 失败时取 conn->lastSendError()，超时由 sync 版本写入）
            bool send(const BaseConnection::ptr& conn,const BaseMessage::ptr& req,AsyncResponse& async_resp,
                     std::chrono::milliseconds timeout = std::chrono::seconds(5),
                     RpcError *err = nullptr)
            {
                if (!conn) { if (err) *err = RpcError::CONN_CLOSED; return false; }
                ReqDescribe::ptr req_desc=newDesc(req,ReqType::ASYNC,err);
                if(req_desc.get()==nullptr)
                {
                    return false;
                }

                armTimer(conn, req_desc, timeout);
                if (!conn->send(req)) //异步请求发送；没进传输层就直接失败，不等 5s 超时
                {
                    LCZ_ERROR("请求发送失败: id=%s", req->rid().c_str());
                    cancel(req->rid());
                    if (err) *err = conn->lastSendError();
                    return false;
                }
                async_resp= req_desc->response.get_future();//获取关联的future对象
                if (err) *err = RpcError::OK;
                return true;
            }
            // 同步发送：内部调用异步 send，阻塞等待响应直到超时或收到结果
            bool send(const BaseConnection::ptr& conn,const BaseMessage::ptr& req,BaseMessage::ptr& resp,
                     std::chrono::milliseconds timeout = std::chrono::seconds(5),
                     RpcError *err = nullptr)
            {
                LCZ_DEBUG("Requestor sync send id=%s, timeout=%ldms", req->rid().c_str(), timeout.count());
                AsyncResponse async_resp;
                if(send(conn,req,async_resp, timeout, err)==false)
                {
                    LCZ_ERROR("Requestor sync send failed id=%s", req->rid().c_str());
                    return false;
                }

                // 使用 wait_for 实现超时
                if(async_resp.wait_for(timeout) == std::future_status::timeout)
                {
                    LCZ_ERROR("Requestor sync recv timeout id=%s", req->rid().c_str());
                    if (auto desc = take(_pending, req->rid())) {
                        recordTimeout();
                        cancelTimer(desc);
                    }
                    if (err) *err = RpcError::TIMEOUT;
                    return false;
                }

                resp=async_resp.get();
                LCZ_DEBUG("Requestor sync recv id=%s", req->rid().c_str());
                if (err) *err = RpcError::OK;
                return true;
            }
            // 回调方式发送：注册回调函数，响应到达时通过 onResponse 触发 cb
            bool send(const BaseConnection::ptr& conn,const BaseMessage::ptr& req,const ReqCallback& cb,
                      RpcError *err = nullptr, std::chrono::milliseconds timeout = std::chrono::seconds(5))
            {
                if (!conn) { if (err) *err = RpcError::CONN_CLOSED; return false; }
                ReqDescribe::ptr req_desc=newDesc(req,ReqType::CALLBACK,err,cb);
                if(req_desc.get()==nullptr)
                {
                    return false;
                }
                armTimer(conn, req_desc, timeout);
                if (!conn->send(req))
                {
                    LCZ_ERROR("回调请求发送失败: id=%s", req->rid().c_str());
                    cancel(req->rid());
                    if (err) *err = conn->lastSendError();
                    return false;
                }
                if (err) *err = RpcError::OK;
                return true;
            }
            private:
            // 创建并注册新的请求描述到映射表，供后续查找和响应匹配
            ReqDescribe::ptr newDesc(const BaseMessage::ptr& req,ReqType req_type,RpcError *err,const ReqCallback& cb=ReqCallback())
            {
                std::unique_lock<std::mutex> lock(_pending->mutex);
                if (_pending->requests.size() >= _max_pending) {
                    static auto &full = METRICS_COUNTER("rpc_pending_rejected_total", "Local capacity rejections", {});
                    full.inc();
                    if (err) *err = RpcError::BACKOFF;
                    return nullptr;
                }
                if (err) *err = RpcError::SERVICE_ERROR;
                ReqDescribe::ptr req_desc=std::make_shared<ReqDescribe>();
                req_desc->reqtype=req_type;
                req_desc->request=req;
                if(req_type==ReqType::CALLBACK&&cb)req_desc->callback=cb;
                if (!_pending->requests.emplace(req->rid(), req_desc).second) return nullptr;
                pendingGauge().inc();
                LCZ_DEBUG("newDesc add id=%s", req->rid().c_str());
                return req_desc;
            }
            // 只有成功取走描述的线程能完成请求，回调不占用请求表锁。
            static ReqDescribe::ptr take(const std::shared_ptr<Pending>& pending, const std::string& id,
                                         const ReqDescribe::ptr& expected = {})
            {
                std::lock_guard<std::mutex> lock(pending->mutex);
                auto it = pending->requests.find(id);
                if (it == pending->requests.end() || (expected && expected != it->second)) return {};
                pendingGauge().dec();
                auto node = pending->requests.extract(it);
                return node.empty() ? nullptr : std::move(node.mapped());
            }

            void armTimer(const BaseConnection::ptr& conn, const ReqDescribe::ptr& desc,
                          std::chrono::milliseconds timeout)
            {
                std::weak_ptr<Pending> weak = _pending;
                auto cancel = conn->scheduleTimeout(timeout,
                    [weak, request = std::weak_ptr<ReqDescribe>(desc), id = desc->request->rid()] {
                        auto pending = weak.lock();
                        auto expected = request.lock();
                        if (pending && expected) expire(pending, id, expected);
                    });
                std::lock_guard<std::mutex> lock(_pending->mutex);
                desc->connection = conn;
                desc->cancel_timer = std::move(cancel);
            }

            static void cancelTimer(const ReqDescribe::ptr& desc)
            {
                auto conn = desc->connection.lock();
                if (conn && desc->cancel_timer) desc->cancel_timer();
            }
        };
    }
}
