#pragma once
#include "requestor.hpp"
#include "general/concepts.hpp"
#include "general/message.hpp"
#include "general/log_system/lcz_log.h"
#include "circuit_breaker.hpp"
#include <future>
#include <functional>

namespace lcz_rpc
{
    namespace client
    {
        // requestor里面的send是对basemessage进行处理
        // 这里的caller是对rpcresponse里面的result进行处理
        //  路径二：call_proto 纯 Proto API，热路径零 JSON
        //  RPC 调用封装类：封装 Requestor，提供同步/future/回调三种调用方式（JSON）+ call_proto（Proto）
        class RpcCaller
        {
        public:
            using ptr = std::shared_ptr<RpcCaller>;
            using RpcAsyncRespose = std::future<Json::Value>;
            using ResponseCallback = std::function<void(const Json::Value &)>;
            RpcCaller(const Requestor::ptr &reqtor, CircuitBreaker::ptr breaker = nullptr)
                : _requestor(reqtor), _breaker(std::move(breaker)) {}

            // 连接不可用（conn 为空）时由 RpcClient 调用。
            // 这条路径拿不到 conn->peerAddress()，所以 host 由调用方传入；
            // 但熔断记账仍统一收敛在 RpcCaller —— 否则「连接已断」这个最强的失败
            // 信号永远进不了熔断器，一个持续不可用的 host 也不会被熔断。
            void onConnectionUnavailable(const std::string &method_name, const std::string &host)
            {
                LCZ_WARN("连接不可用，计入熔断 method=%s host=%s", method_name.c_str(), host.c_str());
                if (_breaker)
                    _breaker->onFailure(method_name, host);
            }

            // 同步 RPC：阻塞等待响应，结果写入 result。
            // err 输出失败原因（供上层重试判定）；timeout 控制单次等待时长（重试尝试可传更短超时）。
            [[nodiscard]] bool call(const BaseConnection::ptr &conn, const std::string &method_name, const Json::Value &params, Json::Value &result,
                                    RpcError *err = nullptr, std::chrono::milliseconds timeout = std::chrono::seconds(5))
            {
                LCZ_DEBUG("RpcCaller sync call method=%s", method_name.c_str());
                std::string host = conn->peerAddress();
                if (_breaker && !_breaker->allowRequest(method_name, host))
                {
                    LCZ_WARN("熔断拒绝 method=%s host=%s", method_name.c_str(), host.c_str());
                    if (err) *err = RpcError::CIRCUIT_OPEN;
                    return false;
                }
                // 构造reqmsg
                RpcRequest::ptr req_msg = MessageFactory::create<RpcRequest>();
                req_msg->setId(uuid());
                req_msg->setMsgType(MsgType::REQ_RPC);
                req_msg->setMethod(method_name);
                req_msg->setParams(params);
                req_msg->setTraceId(uuid()); // 分布式追踪：根 trace_id
                req_msg->setSpanId(uuid());  // 根 span：当前调用跨度 ID（真实 uuid，非占位）
                BaseMessage::ptr resp_msg;
                RpcError send_err = RpcError::TIMEOUT;
                bool ret = _requestor->send(conn, std::dynamic_pointer_cast<BaseMessage>(req_msg), resp_msg, timeout, &send_err);
                if (!ret)
                {
                    LCZ_ERROR("rpc同步请求失败: err=%d", static_cast<int>(send_err));
                    // 本地队列满/载荷错误不代表远端不健康，不能计入熔断
                    if (_breaker && isHostSendFailure(send_err))
                        _breaker->onFailure(method_name, host);
                    if (err) *err = send_err;
                    return false;
                }
                RpcResponse::ptr rpc_respmsg = std::dynamic_pointer_cast<RpcResponse>(resp_msg);
                if (rpc_respmsg.get() == nullptr)
                {
                    LCZ_ERROR("类型向下转换失败失败");
                    if (_breaker)
                        _breaker->onFailure(method_name, host);
                    if (err) *err = RpcError::SERVICE_ERROR;
                    return false;
                }
                if (rpc_respmsg->rcode() != RespCode::SUCCESS)
                {
                    LCZ_ERROR("rpc请求出错：%s", errReason(rpc_respmsg->rcode()).c_str());
                    if (_breaker)
                        _breaker->onFailure(method_name, host);
                    if (err) *err = fromRespCode(rpc_respmsg->rcode());
                    return false;
                }
                result = rpc_respmsg->result();
                LCZ_DEBUG("RpcCaller sync call finish method=%s", method_name.c_str());
                if (_breaker)
                    _breaker->onSuccess(method_name, host);
                if (err) *err = RpcError::OK;
                return true;
            }
            // 异步 RPC：通过 result future 获取结果
            [[nodiscard]] bool call(const BaseConnection::ptr &conn, const std::string &method_name, Json::Value &params, RpcAsyncRespose &result, RpcError *err = nullptr, std::string *rid = nullptr)
            {
                LCZ_DEBUG("RpcCaller future call method=%s", method_name.c_str());

                std::string host = conn->peerAddress();
                if (_breaker && !_breaker->allowRequest(method_name, host))
                {
                    LCZ_WARN("熔断拒绝 method=%s host=%s", method_name.c_str(), host.c_str());
                    if (err) *err = RpcError::CIRCUIT_OPEN;
                    return false;
                }

                // 向服务端发送异步回调请求，设置回调函数，在回调 函数中对pomise设置数据
                auto req_msg = MessageFactory::create<RpcRequest>();
                req_msg->setId(uuid());
                req_msg->setMsgType(MsgType::REQ_RPC);
                req_msg->setMethod(method_name);
                req_msg->setParams(params);
                req_msg->setTraceId(uuid()); // 分布式追踪：根 trace_id
                req_msg->setSpanId(uuid());  // 根 span：当前调用跨度 ID（真实 uuid，非占位）
                BaseMessage::ptr resp_msg;

                auto json_pomise = std::make_shared<std::promise<Json::Value>>(); // 防止作用域结束销毁
                result = json_pomise->get_future();                               /// 创建 Promise-Future 对，通过 get_future() 连接

                Requestor::ReqCallback cb = std::bind(&RpcCaller::callBack, _breaker, json_pomise, method_name,host,std::placeholders::_1);
                RpcError send_err = RpcError::TIMEOUT;
                if (rid) *rid = req_msg->rid();
                bool ret = _requestor->send(conn, std::dynamic_pointer_cast<BaseMessage>(req_msg), cb, &send_err);
                if (!ret)
                {
                    LCZ_ERROR("rpc异步请求失败: err=%d", static_cast<int>(send_err));
                    if (err) *err = send_err;
                    if (_breaker && isHostSendFailure(send_err))
                        _breaker->onFailure(method_name, host);
                    return false;
                }

                return true;
            }
            // 回调式 RPC：响应到达时调用 cb
            [[nodiscard]] bool call(const BaseConnection::ptr &conn, const std::string &method_name, Json::Value &params, const ResponseCallback &cb)
            {
                LCZ_DEBUG("RpcCaller callback call method=%s", method_name.c_str());

                 std::string host = conn->peerAddress();
                if (_breaker && !_breaker->allowRequest(method_name, host))
                {
                    LCZ_WARN("熔断拒绝 method=%s host=%s", method_name.c_str(), host.c_str());
                    return false;
                }

                auto req_msg = MessageFactory::create<RpcRequest>();
                req_msg->setId(uuid());
                req_msg->setMsgType(MsgType::REQ_RPC);
                req_msg->setMethod(method_name);
                req_msg->setParams(params);
                req_msg->setTraceId(uuid()); // 分布式追踪：根 trace_id
                req_msg->setSpanId(uuid());  // 根 span：当前调用跨度 ID（真实 uuid，非占位）
                BaseMessage::ptr resp_msg;

                Requestor::ReqCallback reqcb = std::bind(&RpcCaller::callBackself, _breaker, cb,method_name,host, std::placeholders::_1);
                RpcError send_err = RpcError::TIMEOUT;
                bool ret = _requestor->send(conn, std::dynamic_pointer_cast<BaseMessage>(req_msg), reqcb, &send_err);
                if (!ret)
                {
                    LCZ_ERROR("rpc回调请求失败: err=%d", static_cast<int>(send_err));
                    if (_breaker && isHostSendFailure(send_err))
                        _breaker->onFailure(method_name, host);
                    return false;
                }

                return true;
            }

        private:
            // 异步模式回调：校验 rcode 后设置 promise
            static void callBack(CircuitBreaker::ptr _breaker, std::shared_ptr<std::promise<Json::Value>> result,
                const std::string& method_name,const std::string& host, const BaseMessage::ptr &msg)
            {

                RpcResponse::ptr rpc_respmsg = std::dynamic_pointer_cast<RpcResponse>(msg);
                if (rpc_respmsg.get() == nullptr)
                {
                    LCZ_ERROR("类型向下转换失败失败");
                      if (_breaker)
                        _breaker->onFailure(method_name, host);
                    // 出错必须 set_exception，否则 future 永不就绪，重试循环无法区分「超时」与「业务错误」
                    result->set_exception(std::make_exception_ptr(std::runtime_error("invalid response type")));
                    return;
                }
                if (rpc_respmsg->rcode() != RespCode::SUCCESS)
                {
                    LCZ_ERROR("rpc异步出错：%s", errReason(rpc_respmsg->rcode()).c_str());
                      if (_breaker)
                        _breaker->onFailure(method_name, host);
                    result->set_exception(std::make_exception_ptr(std::runtime_error(errReason(rpc_respmsg->rcode()))));
                    return;
                }
                result->set_value(rpc_respmsg->result()); // 被触发时设置结果
                if (_breaker)
                        _breaker->onSuccess(method_name, host);
            }
            // 回调模式：校验 rcode 后执行用户 cb
            static void callBackself(CircuitBreaker::ptr _breaker, const ResponseCallback &cb, const std::string& method_name,
                const std::string& host, const BaseMessage::ptr &msg)
            {
                RpcResponse::ptr rpc_respmsg = std::dynamic_pointer_cast<RpcResponse>(msg);
                if (rpc_respmsg.get() == nullptr)
                {
                    LCZ_ERROR("类型向下转换失败失败");
                    if (_breaker)
                        _breaker->onFailure(method_name, host);
                    return;
                }
                if (rpc_respmsg->rcode() != RespCode::SUCCESS)
                {
                    LCZ_ERROR("rpc回调出错：%s", errReason(rpc_respmsg->rcode()).c_str());
                    if (_breaker)
                        _breaker->onFailure(method_name, host);
                    return;
                }
                cb(rpc_respmsg->result()); // 使用回调处理结果
                if (_breaker)
                        _breaker->onSuccess(method_name, host);
            }

        public:
            // ---------- 路径二：纯 Proto API ----------
            // 同步 call_proto：Req/Resp 为 protobuf 类型，线缆为二进制，零 JSON
            // error_code 传出参数：成功时写空串；失败时写可读错误分类名(send_failed / backoff / remote_TIMEOUT ...)
            template <ProtoMessage Req, ProtoMessage Resp>
            [[nodiscard]] bool call_proto(const BaseConnection::ptr &conn, const std::string &method_name,
                            const Req &req, Resp *resp,
                            std::chrono::milliseconds timeout = std::chrono::seconds(5),
                            std::string *error_code = nullptr, // 默认5s超时，平衡慢请求与快速失败
                            RpcError *err = nullptr) // 输出失败分类，供上层重试判定
            {
                LCZ_DEBUG("RpcCaller call_proto sync method=%s", method_name.c_str());
                std::string host = conn->peerAddress();
                if (_breaker && !_breaker->allowRequest(method_name, host))
                {
                    LCZ_WARN("熔断拒绝 method=%s host=%s", method_name.c_str(), host.c_str());
                    if (error_code) *error_code = "circuit_open";
                    if (err) *err = RpcError::CIRCUIT_OPEN;
                    return false;
                }
                auto req_msg = MessageFactory::create<ProtoRpcRequest>();
                req_msg->setId(uuid());
                req_msg->setMsgType(MsgType::REQ_RPC_PROTO);
                req_msg->setMethod(method_name);
                req_msg->setTraceId(uuid()); // 分布式追踪：生成根 trace_id
                req_msg->setSpanId(uuid());  // 根 span：当前调用跨度 ID（真实 uuid，非占位）
                std::string body;
                if (!req.SerializeToString(&body))
                {
                    LCZ_ERROR("call_proto: Req::SerializeToString failed");
                    if (error_code) *error_code = "serialize_failed";
                    if (err) *err = RpcError::SERVICE_ERROR;
                    if (_breaker) _breaker->onFailure(method_name, host);
                    return false;
                }
                req_msg->setBody(body);

                BaseMessage::ptr resp_msg;
                RpcError send_err = RpcError::TIMEOUT;
                if (!_requestor->send(conn, std::dynamic_pointer_cast<BaseMessage>(req_msg), resp_msg, timeout, &send_err))
                {
                    LCZ_ERROR("call_proto sync send failed: err=%d", static_cast<int>(send_err));
                    if (error_code) *error_code = (send_err == RpcError::BACKOFF) ? "queue_full" : "send_failed";
                    if (err) *err = send_err;
                    if (_breaker && isHostSendFailure(send_err)) _breaker->onFailure(method_name, host);
                    return false;
                }
                auto proto_resp = std::dynamic_pointer_cast<ProtoRpcResponse>(resp_msg);
                if (!proto_resp)
                {
                    LCZ_ERROR("call_proto: response type not ProtoRpcResponse");
                    if (error_code) *error_code = "parse_failed";
                    if (err) *err = RpcError::SERVICE_ERROR;
                    if (_breaker) _breaker->onFailure(method_name, host);
                    return false;
                }
                if (proto_resp->rcode() == RespCode::BACKOFF)
                {
                    int64_t wait_ms = proto_resp->retryAfterMs();
                    if (wait_ms <= 0) wait_ms = 10; // 兜底 10ms
                    // BACKOFF 不是最终失败，下面还有重试；只有重试也失败才设 error_code = "backoff"
                    LCZ_WARN("call_proto BACKOFF method=%s, 等待 %ldms 后重试一次", method_name.c_str(), wait_ms);
                    std::this_thread::sleep_for(std::chrono::milliseconds(wait_ms));

                    // 重试一次：重新构造请求再发，复用 trace_id 保持调用链完整
                    auto retry_req = MessageFactory::create<ProtoRpcRequest>();
                    retry_req->setId(uuid());
                    retry_req->setMsgType(MsgType::REQ_RPC_PROTO);
                    retry_req->setMethod(method_name);
                    retry_req->setBody(body); // 复用已序列化的 body
                    retry_req->setTraceId(req_msg->trace_id()); // 复用原始 trace_id
                    retry_req->setSpanId(req_msg->span_id());   // 复用同一 span，重试不另起跨度
                    BaseMessage::ptr retry_resp;
                    RpcError retry_send_err = RpcError::TIMEOUT;
                    if (!_requestor->send(conn, std::dynamic_pointer_cast<BaseMessage>(retry_req), retry_resp, timeout, &retry_send_err))
                    {
                        LCZ_ERROR("call_proto BACKOFF 重试 send 失败: err=%d", static_cast<int>(retry_send_err));
                        if (error_code) *error_code = (retry_send_err == RpcError::BACKOFF) ? "queue_full" : "send_failed";
                        if (err) *err = retry_send_err;
                        if (_breaker && isHostSendFailure(retry_send_err)) _breaker->onFailure(method_name, host);
                        return false;
                    }
                    proto_resp = std::dynamic_pointer_cast<ProtoRpcResponse>(retry_resp);
                    if (!proto_resp)
                    {
                        LCZ_ERROR("call_proto BACKOFF 重试: response type not ProtoRpcResponse");
                        if (error_code) *error_code = "parse_failed";
                        if (err) *err = RpcError::SERVICE_ERROR;
                        if (_breaker) _breaker->onFailure(method_name, host);
                        return false;
                    }
                    if (proto_resp->rcode() == RespCode::BACKOFF)
                    {
                        LCZ_ERROR("call_proto BACKOFF 重试再次被拒绝 method=%s", method_name.c_str());
                        if (error_code) *error_code = "backoff";
                        if (err) *err = RpcError::BACKOFF;
                        if (_breaker) _breaker->onFailure(method_name, host);
                        return false;
                    }
                    // 重试后继续走 SUCCESS 校验路径
                }
                if (proto_resp->rcode() != RespCode::SUCCESS)
                {
                    LCZ_ERROR("call_proto error: %s", errReason(proto_resp->rcode()).c_str());
                    if (error_code) *error_code = std::string("remote_") + errReason(proto_resp->rcode());
                    if (err) *err = fromRespCode(proto_resp->rcode());
                    if (_breaker) _breaker->onFailure(method_name, host);
                    return false;
                }
                if (!resp->ParseFromString(proto_resp->body()))
                {
                    LCZ_ERROR("call_proto: Resp::ParseFromString failed");
                    if (error_code) *error_code = "parse_failed";
                    if (err) *err = RpcError::SERVICE_ERROR;
                    if (_breaker) _breaker->onFailure(method_name, host);
                    return false;
                }
                LCZ_DEBUG("RpcCaller call_proto sync finish method=%s", method_name.c_str());
                if (_breaker) _breaker->onSuccess(method_name, host);
                if (err) *err = RpcError::OK;
                return true;
            }

            // 异步 call_proto：通过 future<Resp> 获取结果（Resp 需默认构造）
            template <ProtoMessage Req, ProtoMessage Resp>
            [[nodiscard]] bool call_proto(const BaseConnection::ptr &conn, const std::string &method_name,
                            const Req &req, std::future<Resp> *out_future,
                            std::chrono::milliseconds timeout = std::chrono::seconds(5)) // 默认5s超时，平衡慢请求与快速失败
            {
                LCZ_DEBUG("RpcCaller call_proto async method=%s", method_name.c_str());
                std::string host = conn->peerAddress();
                if (_breaker && !_breaker->allowRequest(method_name, host))
                {
                    LCZ_WARN("熔断拒绝 method=%s host=%s", method_name.c_str(), host.c_str());
                    return false;
                }
                auto req_msg = MessageFactory::create<ProtoRpcRequest>();
                req_msg->setId(uuid());
                req_msg->setMsgType(MsgType::REQ_RPC_PROTO);
                req_msg->setMethod(method_name);
                req_msg->setTraceId(uuid()); // 分布式追踪：生成根 trace_id
                req_msg->setSpanId(uuid());  // 根 span：当前调用跨度 ID（真实 uuid，非占位）
                std::string body;
                if (!req.SerializeToString(&body))
                {
                    LCZ_ERROR("call_proto async: Req::SerializeToString failed");
                    if (_breaker) _breaker->onFailure(method_name, host);
                    return false;
                }
                req_msg->setBody(body);

                auto prom = std::make_shared<std::promise<Resp>>();
                *out_future = prom->get_future();
                Requestor::ReqCallback cb = [_breaker = _breaker, prom, method_name, host](const BaseMessage::ptr &msg)
                {
                    auto pr = std::dynamic_pointer_cast<ProtoRpcResponse>(msg);
                    if (!pr)
                    {
                        LCZ_ERROR("call_proto async: response type not ProtoRpcResponse");
                        if (_breaker) _breaker->onFailure(method_name, host);
                        prom->set_exception(std::make_exception_ptr(std::runtime_error("invalid response type")));
                        return;
                    }
                    if (pr->rcode() != RespCode::SUCCESS)
                    {
                        if (_breaker) _breaker->onFailure(method_name, host);
                        prom->set_exception(std::make_exception_ptr(std::runtime_error(errReason(pr->rcode()))));
                        return;
                    }
                    Resp r;
                    if (!r.ParseFromString(pr->body()))
                    {
                        if (_breaker) _breaker->onFailure(method_name, host);
                        prom->set_exception(std::make_exception_ptr(std::runtime_error("ParseFromString failed")));
                        return;
                    }
                    if (_breaker) _breaker->onSuccess(method_name, host);
                    prom->set_value(std::move(r));
                };
                RpcError send_err = RpcError::TIMEOUT;
                if (!_requestor->send(conn, std::dynamic_pointer_cast<BaseMessage>(req_msg), cb, &send_err, timeout))
                {
                    LCZ_ERROR("call_proto async send failed: err=%d", static_cast<int>(send_err));
                    if (_breaker && isHostSendFailure(send_err)) _breaker->onFailure(method_name, host);
                    return false;
                }
                return true;
            }

            // 回调式 call_proto
            template <ProtoMessage Req, ProtoMessage Resp>
            [[nodiscard]] bool call_proto(const BaseConnection::ptr &conn, const std::string &method_name,
                            const Req &req, std::function<void(const Resp &)> on_success,
                            std::function<void(RespCode)> on_error = nullptr)
            {
                LCZ_DEBUG("RpcCaller call_proto callback method=%s", method_name.c_str());
                std::string host = conn->peerAddress();
                if (_breaker && !_breaker->allowRequest(method_name, host))
                {
                    LCZ_WARN("熔断拒绝 method=%s host=%s", method_name.c_str(), host.c_str());
                    return false;
                }
                auto req_msg = MessageFactory::create<ProtoRpcRequest>();
                req_msg->setId(uuid());
                req_msg->setMsgType(MsgType::REQ_RPC_PROTO);
                req_msg->setMethod(method_name);
                req_msg->setTraceId(uuid()); // 分布式追踪：生成根 trace_id
                req_msg->setSpanId(uuid());  // 根 span：当前调用跨度 ID（真实 uuid，非占位）
                std::string body;
                if (!req.SerializeToString(&body))
                {
                    LCZ_ERROR("call_proto callback: Req::SerializeToString failed");
                    if (on_error) on_error(RespCode::INVALID_MSG);
                    if (_breaker) _breaker->onFailure(method_name, host);
                    return false;
                }
                req_msg->setBody(body);

                Requestor::ReqCallback cb = [_breaker = _breaker, on_success, on_error, method_name, host](const BaseMessage::ptr &msg)
                {
                    auto pr = std::dynamic_pointer_cast<ProtoRpcResponse>(msg);
                    if (!pr)
                    {
                        LCZ_ERROR("call_proto callback: response type not ProtoRpcResponse");
                        if (on_error) on_error(RespCode::INVALID_MSG);
                        if (_breaker) _breaker->onFailure(method_name, host);
                        return;
                    }
                    if (pr->rcode() != RespCode::SUCCESS)
                    {
                        if (on_error) on_error(pr->rcode());
                        if (_breaker) _breaker->onFailure(method_name, host);
                        return;
                    }
                    Resp r;
                    if (!r.ParseFromString(pr->body()))
                    {
                        if (on_error) on_error(RespCode::PARSE_FAILED);
                        if (_breaker) _breaker->onFailure(method_name, host);
                        return;
                    }
                    if (_breaker) _breaker->onSuccess(method_name, host);
                    if (on_success) on_success(r);
                };
                RpcError send_err = RpcError::TIMEOUT;
                if (!_requestor->send(conn, std::dynamic_pointer_cast<BaseMessage>(req_msg), cb, &send_err))
                {
                    LCZ_ERROR("call_proto callback send failed: err=%d", static_cast<int>(send_err));
                    if (_breaker && isHostSendFailure(send_err)) _breaker->onFailure(method_name, host);
                    return false;
                }
                return true;
            }

        private:
            // 发送阶段失败是否说明「远端/链路」不健康（才计入熔断）。
            // BACKOFF=本地发送队列满、SERVICE_ERROR=本地载荷/序列化问题，都不代表远端故障。
            static bool isHostSendFailure(RpcError e)
            {
                return e == RpcError::TIMEOUT || e == RpcError::CONN_CLOSED;
            }
            // 服务端响应码 → 客户端错误分类：仅 TIMEOUT/BACKOFF 可重试，其余业务错误不可重试
            static RpcError fromRespCode(RespCode code)
            {
                switch (code)
                {
                    case RespCode::TIMEOUT: return RpcError::TIMEOUT;
                    case RespCode::CONNECTION_CLOSED: return RpcError::CONN_CLOSED;
                    case RespCode::BACKOFF: return RpcError::BACKOFF;
                    default:                return RpcError::SERVICE_ERROR;
                }
            }
        private:
            Requestor::ptr _requestor;
            CircuitBreaker::ptr _breaker;
        };
    }
}