#pragma once
#include <iostream>
#include "requestor.hpp"
#include "caller.hpp"
#include "general/concepts.hpp"
#include "circuit_breaker.hpp"
#include "rpc_registry.hpp"
#include "rpc_topic.hpp"
#include "selection_profile.hpp"
#include <string>
#include <vector>
#include <unordered_set>
#include <cstdlib>
#include <chrono>
#include <thread>
#include <random>
#include "general/publicconfig.hpp"
#include "general/log_system/lcz_log.h"
#include "general/metrics_hooks.hpp"
#include "server/memory_circuit_store.hpp"

namespace lcz_rpc
{
    
    namespace client
    {
        // 注册中心客户端类：服务提供者用，向注册中心注册/上报负载/发送心跳
        class ClientRegistry
        {
        public:
            using ptr = std::shared_ptr<ClientRegistry>;
            ClientRegistry(const std::string &ip, int port)
                : _requestor(std::make_shared<Requestor>()), _provider(std::make_shared<Provider>(_requestor)), _dispacher(std::make_shared<Dispacher>())
            {
                auto resp_cb = std::bind(&client::Requestor::onResponse, _requestor.get(), std::placeholders::_1, std::placeholders::_2);

                auto msg_cb = std::bind(&Dispacher::onMessage, _dispacher.get(), std::placeholders::_1, std::placeholders::_2);
                _dispacher->registerhandler<BaseMessage>(lcz_rpc::MsgType::RSP_RPC, resp_cb);
                _dispacher->registerhandler<BaseMessage>(lcz_rpc::MsgType::RSP_RPC_PROTO, resp_cb);
                _dispacher->registerhandler<BaseMessage>(lcz_rpc::MsgType::RSP_SERVICE, resp_cb);
                //注册REQ_SERVICE消息处理回调（注册中心可能发送上线/下线通知，虽然提供者通常不需要处理，但需要注册以避免报错）
                _dispacher->registerhandler<ServiceRequest>(lcz_rpc::MsgType::REQ_SERVICE,
                    [](const BaseConnection::ptr& conn, ServiceRequest::ptr& msg){
                        // 提供者不需要处理上线/下线通知，直接忽略
                        LCZ_DEBUG("ClientRegistry收到REQ_SERVICE消息，忽略");
                    });
                _client = lcz_rpc::ClientFactory::create(ip, port);
                _client->setMessageCallback(msg_cb);
                _client->connect();
            }
            // 向注册中心注册服务方法
            bool methodRegistry(const std::string &method, const HostInfo &host,int load)
            {
                if (!ensureConnected()) { LCZ_ERROR("连接获取失败,无法注册服务:%s", method.c_str()); return false; }
                return _provider->methodRegistry(_client->connection(), method, host, load);
            }
            // 向注册中心上报负载
            bool reportLoad(const std::string &method, const HostInfo &host,int load)
            {
                if (!ensureConnected()) { LCZ_ERROR("连接获取失败,无法上报负载:%s", method.c_str()); return false; }
                return _provider->reportLoad(_client->connection(), method, host, load);
            }
            // 向注册中心发送提供者心跳
            bool heartbeatProvider(const std::string &method, const HostInfo &host)
            {
                if (!ensureConnected()) { LCZ_ERROR("连接获取失败,无法发送心跳:%s", method.c_str()); return false; }
                return _provider->heartbeatProvider(_client->connection(), method, host);
            }

        private:
            // 确保连接有效，断开则重连
            bool ensureConnected()
            {
                if (_client->connected()) return true;
                LCZ_WARN("[ClientRegistry] 连接断开，尝试重连...");
                _client->connect();
                if (_client->connected())
                {
                    LCZ_INFO("[ClientRegistry] 重连成功");
                    return true;
                }
                LCZ_ERROR("[ClientRegistry] 重连失败");
                return false;
            }

            BaseClient::ptr _client;
            Requestor::ptr _requestor;
            client::Provider::ptr _provider;
            Dispacher::ptr _dispacher;

        };
        // 服务发现客户端类：向注册中心发现服务，维护主机缓存，支持健康检查
        class ClientDiscover
        {
        public:
            using ptr = std::shared_ptr<ClientDiscover>;
            ~ClientDiscover()
            {
                if (_health_loop_ptr) {
                    _health_loop_ptr->Quit();
                }
                if (_client) {
                    _client->shutdown();
                }
            }
            ClientDiscover(const std::string &ip, int port,const Discover::OfflineCallback &cb)
                : _requestor(std::make_shared<Requestor>()), _discover(std::make_shared<Discover>(_requestor, cb)), _dispacher(std::make_shared<Dispacher>())
            {
                auto resp_cb = std::bind(&client::Requestor::onResponse, _requestor.get(), std::placeholders::_1, std::placeholders::_2);
                auto req_cb = std::bind(&client::Discover::onserviceRequest, _discover.get(), std::placeholders::_1, std::placeholders::_2);
                auto msg_cb = std::bind(&Dispacher::onMessage, _dispacher.get(), std::placeholders::_1, std::placeholders::_2);
                _dispacher->registerhandler<BaseMessage>(lcz_rpc::MsgType::RSP_RPC, resp_cb);
                _dispacher->registerhandler<BaseMessage>(lcz_rpc::MsgType::RSP_RPC_PROTO, resp_cb);
                _dispacher->registerhandler<BaseMessage>(lcz_rpc::MsgType::RSP_SERVICE, resp_cb);
                _dispacher->registerhandler<ServiceRequest>(lcz_rpc::MsgType::REQ_SERVICE, req_cb);
                _client = lcz_rpc::ClientFactory::create(ip, port);
                _client->setMessageCallback(msg_cb);
                _client->connect();
                // 启动健康检查线程：定期 force_remote=true 拉取最新主机列表，兜底缓存失效
                _health_loop_ptr = _health_loop.startLoop();
                _health_loop_ptr->runEvery(_hb_config.heartbeat_interval_sec, [this]{
                    std::vector<std::string> methods;
                    {
                        std::unique_lock<std::mutex> lock(_tracked_mutex);
                        methods.assign(_tracked_methods.begin(), _tracked_methods.end());
                    }
                    if (methods.empty()) return;

                    auto conn = _client->connection();
                    if (!conn || !conn->connected()) {
                        LCZ_WARN("[ClientDiscover-健康检查] 连接断开，暂不刷新");
                        return;
                    }

                    for (const auto& method : methods) {
                        HostDetail detail;
                        if (_discover->serviceDiscover(conn, method, detail, LoadBalanceStrategy::ROUND_ROBIN, true)) {
                            LCZ_DEBUG("[ClientDiscover-健康检查] method=%s 刷新成功 host=%s:%d load=%d",
                                 method.c_str(), detail.host.first.c_str(), detail.host.second, detail.load);
                        } else {
                            LCZ_WARN("[ClientDiscover-健康检查] method=%s 刷新失败，等待下次调用重新发现", method.c_str());
                        }
                    }
                });
            }

            // 发现服务，返回主机详情（支持负载均衡），结果写入 detail_bylast
            bool serviceDiscover(const std::string &method, HostDetail &detail_bylast,LoadBalanceStrategy strategy, const std::string &key = {}) {
                std::vector<HostDetail> details;
                if (!serviceDiscover(method, details, strategy, key) || details.empty())
                    return false;
                detail_bylast = details.front();
                return true;
            }
            // 注入序列化器到内部客户端
            void setSerializer(std::shared_ptr<ISerializer> s) { if (_client) _client->setSerializer(s); }
            // 发现服务，返回主机信息（支持负载均衡）
            bool serviceDiscover(const std::string &method, HostInfo &host,LoadBalanceStrategy strategy, const std::string &key = {}) {
                std::vector<HostDetail> details;
                if (!serviceDiscover(method, details, strategy, key) || details.empty())
                    return false;
                host = details.front().host;
                return true;
            }
            // 发现服务（候选列表版本）：返回按策略排序的全部主机，重试时逐个尝试
            bool serviceDiscover(const std::string &method, std::vector<HostDetail> &details,LoadBalanceStrategy strategy, const std::string &key = {}) {
                auto conn = _client->connection();
                if(conn.get() == nullptr || conn->connected() == false)
                {
                    LCZ_ERROR("连接获取失败,无法发现服务:%s", method.c_str());
                    return false;
                }
                if (_discover->serviceDiscover(conn, method, details, strategy, false, key)) {
                    {
                        std::unique_lock<std::mutex> lock(_tracked_mutex);
                        _tracked_methods.insert(method);
                    }
                    return true;
                }
                return false;  // 别忘记有返回
            }
        private:
            BaseClient::ptr _client;
            Requestor::ptr _requestor;
            Discover::ptr _discover;
            Dispacher::ptr _dispacher;
            std::unordered_set<std::string> _tracked_methods;// 已经发现的 method 集合
            std::mutex _tracked_mutex;//方法集合互斥锁

            HeartbeatConfig _hb_config;//健康检查配置
            EventLoopThread _health_loop;//健康检查线程
            EventLoop* _health_loop_ptr = nullptr;//健康检查线程指针
        };

        // HostInfo 的哈希仿函数：std::pair 没有 std::hash 特化，需要自定义
        struct HostInfoHash
        {
            size_t operator()(const HostInfo &host)const
            {
                return std::hash<std::string>{}(host.first + std::to_string(host.second));
            }
        };

        // 从候选列表取下一个没试过的 host。全部试过后清空重来，
        // 保证单实例集群（只有 1 个候选）仍能按 max_retries 重试。
        inline const HostDetail *pickUntriedCandidate(const std::vector<HostDetail> &candidates,
                                                      std::unordered_set<HostInfo, HostInfoHash> &tried)
        {
            if (candidates.empty()) return nullptr;
            for (const auto &candidate : candidates)
                if (tried.find(candidate.host) == tried.end())
                    return &candidate;
            tried.clear();
            return &candidates.front();
        }

        // 指数退避 + 全抖动：delay = random(0, min(max_ms, base_ms * 2^attempt))
        // 全抖动（random[0,exp]）比等比例抖动更能抑制惊群效应，AWS 架构博客推荐。
        inline std::chrono::milliseconds backoffDelayMs(const RetryConfig &cfg, int attempt)
        {
            thread_local std::mt19937_64 rng(std::random_device{}());
            int64_t exp = std::min<int64_t>(static_cast<int64_t>(cfg.base_ms) * (int64_t{1} << attempt), cfg.max_ms);
            if (exp <= 0) exp = 1;
            std::uniform_int_distribution<int64_t> dist(0, exp);
            return std::chrono::milliseconds(dist(rng));
        }

        // RPC 客户端类：支持直连或服务发现，提供同步/异步/回调三种 RPC 调用
        class RpcClient
        {
        public:
            using ptr = std::shared_ptr<RpcClient>;
            ~RpcClient()
            {
                // 先停止下线通知，再关闭业务连接，最后才释放消息派发器。
                _discover_client.reset();
                _rpc_clients.clear();
                _rpc_client.reset();
            }
            // enablediscover 是否开启服务发现
            RpcClient(bool enablediscover, const std::string &ip, int port)
                : _enablediscover(enablediscover),
                  _breaker(makeBreaker()),
                  _requestor(std::make_shared<Requestor>()),
                  _caller(std::make_shared<RpcCaller>(_requestor, _breaker)),
                  _dispacher(std::make_shared<Dispacher>()),
                  _loadbalance_strategy(LoadBalanceStrategy::ROUND_ROBIN),
                  _retry_config(makeRetryConfig())
            {
                auto resp_cb = std::bind(&client::Requestor::onResponse, _requestor.get(), std::placeholders::_1, std::placeholders::_2);
                _dispacher->registerhandler<BaseMessage>(lcz_rpc::MsgType::RSP_RPC, resp_cb);
                _dispacher->registerhandler<BaseMessage>(lcz_rpc::MsgType::RSP_RPC_PROTO, resp_cb);
                if (_enablediscover)
                {
                    auto offlinecb = std::bind(&RpcClient::delClient, this, std::placeholders::_1);
                    _discover_client = std::make_shared<ClientDiscover>(ip, port, offlinecb); // 设置服务下线删除长连接
                }
                else
                {
                    _direct_host = HostInfo(ip, port);
                    auto msg_cb = std::bind(&Dispacher::onMessage, _dispacher.get(), std::placeholders::_1, std::placeholders::_2);
                    _rpc_client = lcz_rpc::ClientFactory::create(ip, port);
                    _rpc_client->setMessageCallback(msg_cb);
                    _rpc_client->setCloseCallback([req = _requestor](const BaseConnection::ptr &conn) {
                        req->onDisconnect(conn);
                    });
                    _rpc_client->connect();
                }

            }
            // 注入序列化器，默认 ProtobufSerializer
            void setSerializer(std::shared_ptr<ISerializer> s)
            {
                if (!s) return;
                std::lock_guard<std::mutex> lock(_mutex);
                _serializer = s;
                if (_rpc_client) _rpc_client->setSerializer(s);
                for (auto &[host, client] : _rpc_clients) client->setSerializer(s);
            }
            // 设置负载均衡策略
            void setloadbalanceStrategy(LoadBalanceStrategy strategy)
            {
                _loadbalance_strategy = strategy;
            }
            // 同步 RPC 调用（带指数退避重试）：
            // 每次尝试重新走服务发现/负载均衡选 host，失败后按错误分类决定是否重试。
            // 可重试错误（超时/断连/熔断打开/限流退避）则指数退避 + 全抖动后再试，最多 max_retries 次。
            // 首次尝试用默认 5s 超时，重试尝试用更短超时（retry_timeout_ms），避免尾延迟被重试放大。
            [[nodiscard]] bool call(const std::string &method_name, const Json::Value &params, Json::Value &result, const std::string &key = {})
            {
                RpcError err = RpcError::OK;
                const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
                std::vector<HostDetail> candidates;
                if (!getCandidates(method_name, key, candidates)) return false;
                std::unordered_set<HostInfo, HostInfoHash> tried;
                for (int attempt = 0; ; ++attempt)
                {
                    if (attempt > 0) {
                        static auto &retries = METRICS_COUNTER("rpc_client_retries_total", "RPC retry attempts", {});
                        retries.inc();
                    }
                    const HostDetail *detail = pickUntriedCandidate(candidates, tried);
                    if (detail == nullptr) return false;
                    HostInfo host = detail->host;
                    tried.insert(host);
                    BaseClient::ptr client = clientForHost(host);
                    if (client.get() == nullptr)
                    {
                        LCZ_ERROR("服务获取失败：%s", method_name.c_str());
                        return false;
                    }
                    auto conn = client->connection();
                    bool ok;
                    if (!conn)
                    {
                        LCZ_ERROR("连接已断开，服务调用失败：%s", method_name.c_str());
                        // 连接不可用同样是一次失败，必须计入熔断器：
                        // 这条路径不进 RpcCaller，熔断器就永远看不到「该 host 已断」
                        _caller->onConnectionUnavailable(method_name, hostKey(host));
                        ok = false;
                        err = RpcError::CONN_CLOSED;
                    }
                    else
                    {
                        // 首次 5s 超时，重试尝试用更短超时，快速换 host 重发
                        auto timeout = std::chrono::duration_cast<std::chrono::milliseconds>(
                            deadline - std::chrono::steady_clock::now());
                        if (attempt > 0)
                            timeout = std::min(timeout, std::chrono::milliseconds(_retry_config.retry_timeout_ms));
                        if (timeout.count() <= 0) return false;
                        ok = _caller->call(conn, method_name, params, result, &err, timeout);
                    }
                    if (ok) return true;
                    if (!isRetryable(err) || attempt >= _retry_config.max_retries) return false;
                    LCZ_WARN("RPC 调用失败 method=%s err=%d，第 %d 次重试", method_name.c_str(), static_cast<int>(err), attempt + 1);
                    auto delay = backoffDelayMs(_retry_config, attempt);
                    if (delay >= deadline - std::chrono::steady_clock::now()) return false;
                    std::this_thread::sleep_for(delay);
                }
            }
            // 异步 RPC 调用，通过 future 获取结果（带指数退避重试）
            // 重试语义下必须等待本次尝试的结果才能决定是否重试，因此会阻塞最多 timeout：
            // 返回 true 时 result 一定已经就绪（成功 value 或业务错误 exception 交给调用方）。
            [[nodiscard]] bool call(const std::string &method_name, Json::Value &params, RpcCaller::RpcAsyncRespose &result, const std::string &key = {})
            {
                RpcError err = RpcError::OK;
                const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
                std::vector<HostDetail> candidates;
                if (!getCandidates(method_name, key, candidates)) return false;
                std::unordered_set<HostInfo, HostInfoHash> tried;
                for (int attempt = 0; ; ++attempt)
                {
                    if (attempt > 0) {
                        static auto &retries = METRICS_COUNTER("rpc_client_retries_total", "RPC retry attempts", {});
                        retries.inc();
                    }
                    const HostDetail *detail = pickUntriedCandidate(candidates, tried);
                    if (detail == nullptr) return false;
                    HostInfo host = detail->host;
                    tried.insert(host);
                    BaseClient::ptr client = clientForHost(host);
                    if (client.get() == nullptr)
                    {
                        LCZ_ERROR("服务获取失败：%s", method_name.c_str());
                        return false;
                    }
                    auto conn = client->connection();
                    if (!conn)
                    {
                        LCZ_ERROR("连接已断开，服务调用失败：%s", method_name.c_str());
                        // 连接不可用同样是一次失败，必须计入熔断器（详见同步 call）
                        _caller->onConnectionUnavailable(method_name, hostKey(host));
                        err = RpcError::CONN_CLOSED;
                    }
                    else
                    {
                        // 首次 5s 超时，重试尝试用更短超时，快速换 host 重发
                        auto timeout = std::chrono::duration_cast<std::chrono::milliseconds>(
                            deadline - std::chrono::steady_clock::now());
                        if (attempt > 0)
                            timeout = std::min(timeout, std::chrono::milliseconds(_retry_config.retry_timeout_ms));
                        if (timeout.count() <= 0) return false;
                        RpcCaller::RpcAsyncRespose fut;
                        std::string rid;
                        bool sent = _caller->call(conn, method_name, params, fut, &err, &rid);
                        if (sent && fut.wait_for(timeout) == std::future_status::ready)
                        {
                            // 就绪：成功 value 或业务错误 exception 都交给调用方，不再重试
                            result = std::move(fut);
                            return true;
                        }
                        // sent==false：err 已由 call 填充（熔断拒绝=CIRCUIT_OPEN，
                        // 发送失败=CONN_CLOSED，本地队列满=BACKOFF）
                        // 未就绪：超时，需要换 host 重试
                        if (sent) { _requestor->cancel(rid); err = RpcError::TIMEOUT; }
                    }
                    if (!isRetryable(err) || attempt >= _retry_config.max_retries) return false;
                    LCZ_WARN("RPC 异步调用失败 method=%s err=%d，第 %d 次重试", method_name.c_str(), static_cast<int>(err), attempt + 1);
                    auto delay = backoffDelayMs(_retry_config, attempt);
                    if (delay >= deadline - std::chrono::steady_clock::now()) return false;
                    std::this_thread::sleep_for(delay);
                }
            }
            // 回调式 RPC 调用（无重试，但按候选顺序跳过不可用主机）
            [[nodiscard]] bool call(const std::string &method_name, Json::Value &params, const RpcCaller::ResponseCallback &cb, const std::string &key = {})
            {
                std::vector<HostDetail> candidates;
                if (!getCandidates(method_name, key, candidates)) return false;
                for (const auto &detail : candidates)
                {
                    HostInfo host = detail.host;
                    BaseClient::ptr client = clientForHost(host);
                    if (client.get() == nullptr) continue;
                    auto conn = client->connection();
                    if (!conn)
                    {
                        LCZ_ERROR("连接已断开，服务调用失败：%s", method_name.c_str());
                        // 连接不可用同样是一次失败，必须计入熔断器（详见同步 call）
                        _caller->onConnectionUnavailable(method_name, hostKey(host));
                        continue; // 换下一个候选
                    }
                    if (_caller->call(conn, method_name, params, cb))
                        return true; // 已提交到传输层，回调由响应线程触发
                    // 熔断打开或发送失败：换下一个候选
                }
                return false;
            }
            // 纯 Proto RPC 调用（含 Prometheus 客户端指标）
            template<ProtoMessage Req, ProtoMessage Resp>
            [[nodiscard]] bool call_proto(const std::string &method_name, const Req &req, Resp *resp,
                           std::chrono::milliseconds timeout = std::chrono::seconds(5),
                           const std::string &key = {})
            {
                RpcError err = RpcError::OK;
                const auto deadline = std::chrono::steady_clock::now() + timeout;
                std::vector<HostDetail> candidates;
                if (!getCandidates(method_name, key, candidates)) return false;
                std::unordered_set<HostInfo, HostInfoHash> tried;
                for (int attempt = 0; ; ++attempt)
                {
                    if (attempt > 0) {
                        static auto &retries = METRICS_COUNTER("rpc_client_retries_total", "RPC retry attempts", {});
                        retries.inc();
                    }
                    const HostDetail *detail = pickUntriedCandidate(candidates, tried);
                    if (detail == nullptr) return false;
                    HostInfo host = detail->host;
                    tried.insert(host);
                    BaseClient::ptr client = clientForHost(host);
                    if (client.get() == nullptr)
                    {
                        LCZ_ERROR("服务获取失败：%s", method_name.c_str());
                        return false;
                    }
                    auto conn = client->connection();
                    bool ok;
                    std::chrono::milliseconds retry_after{0};
                    if (!conn)
                    {
                        LCZ_ERROR("连接已断开，服务调用失败：%s", method_name.c_str());
                        // 连接不可用同样是一次失败，必须计入熔断器（详见同步 call）
                        _caller->onConnectionUnavailable(method_name, hostKey(host));
                        ok = false;
                        err = RpcError::CONN_CLOSED;
                    }
                    else
                    {
                        // 首次用调用方传入的 timeout，重试尝试用更短超时，快速换 host 重发
                        auto attempt_timeout = std::chrono::duration_cast<std::chrono::milliseconds>(
                            deadline - std::chrono::steady_clock::now());
                        if (attempt > 0)
                            attempt_timeout = std::min(attempt_timeout, std::chrono::milliseconds(_retry_config.retry_timeout_ms));
                        if (attempt_timeout.count() <= 0) return false;
                        // ---- Prometheus 客户端指标埋点 ----
                        // onClientSend: rpc_client_requests_total +1、in-flight 并发 +1
                        // onClientRecv: RTT 入直方图、并发 -1、失败时按具体错误类型计数
                        // 这里测到的是"端到端 RTT"（含网络+服务端处理），
                        // 与服务端 rpc_request_duration_us（仅 handler 耗时）互补
                        auto t1 = std::chrono::steady_clock::now();
                        lcz_rpc::metrics::MetricHooks::onClientSend(method_name);
                        std::string error_code;
                        ok = _caller->call_proto(conn, method_name, req, resp, attempt_timeout, &error_code, &err, &retry_after);
                        auto t2 = std::chrono::steady_clock::now();
                        double lat = std::chrono::duration_cast<std::chrono::microseconds>(t2 - t1).count();
                        lcz_rpc::metrics::MetricHooks::onClientRecv(method_name, lat, error_code);
                    }
                    if (ok) return true;
                    if (!isRetryable(err) || attempt >= _retry_config.max_retries) return false;
                    LCZ_WARN("RPC call_proto 调用失败 method=%s err=%d，第 %d 次重试", method_name.c_str(), static_cast<int>(err), attempt + 1);
                    auto delay = std::max(retry_after, backoffDelayMs(_retry_config, attempt));
                    if (delay >= deadline - std::chrono::steady_clock::now()) return false;
                    std::this_thread::sleep_for(delay);
                }
            }

        private:
            // 断路器状态只保存在进程内。Etcd 后端已删除：它按实例做 key、
            // 依赖 LWW 且只在首次访问时懒加载，无法提供多实例共享语义，
            // 反而在调用线程上同步跑 3s curl，且 save 失败被忽略。
            static CircuitBreaker::ptr makeBreaker()
            {
                CircuitConfig cfg;
                const char *env;
                if ((env = std::getenv("LCZ_CB_WINDOW_SIZE")))      cfg.window_size = std::atoi(env);
                if ((env = std::getenv("LCZ_CB_MIN_CALLS")))        cfg.min_calls = std::atoi(env);
                // 兼容旧变量：语义已从「连续失败阈值」变为「窗口最小样本数」
                else if ((env = std::getenv("LCZ_CB_FAILURE_THRESHOLD"))) cfg.min_calls = std::atoi(env);
                if ((env = std::getenv("LCZ_CB_FAILURE_RATIO")))    cfg.failure_ratio_percent = std::atoi(env);
                if ((env = std::getenv("LCZ_CB_OPEN_DURATION")))    cfg.open_duration_sec = std::atoi(env);
                if ((env = std::getenv("LCZ_CB_HALF_OPEN_MAX")))    cfg.half_open_max_req = std::atoi(env);

                return std::make_shared<CircuitBreaker>(
                    cfg,
                    std::make_shared<lcz_rpc::server::MemoryCircuitStore>());
            }

            // 根据环境变量 LCZ_RETRY_* 读取指数退避重试配置
            static RetryConfig makeRetryConfig()
            {
                RetryConfig cfg;
                const char *env;
                if ((env = std::getenv("LCZ_RETRY_MAX_RETRIES"))) cfg.max_retries = std::atoi(env);
                if ((env = std::getenv("LCZ_RETRY_BASE_MS")))      cfg.base_ms = std::atoi(env);
                if ((env = std::getenv("LCZ_RETRY_MAX_MS")))       cfg.max_ms = std::atoi(env);
                if ((env = std::getenv("LCZ_RETRY_TIMEOUT_MS")))   cfg.retry_timeout_ms = std::atoi(env);
                return cfg;
            }

            // 收到 OFFLINE 通知时：连接池移除 → 熔断器清理
            void delClient(const HostInfo &host)
            {
                BaseClient::ptr retired;
                {
                    std::lock_guard<std::mutex> lock(_mutex);
                    auto node = _rpc_clients.extract(host);
                    if (!node.empty()) retired = std::move(node.mapped());
                }
                _breaker->removeHost(hostKey(host));
            }
            // 创建新连接（阻塞建连）并原子插入连接池。
            // 双重检查：connect 阻塞期间可能有别的线程已抢先为该 host 建好连接，
            // 此时关闭本次冗余连接并复用已有连接，避免互相覆盖导致正在使用的连接被析构。
            BaseClient::ptr newClient(const HostInfo &host)
            {
                auto msg_cb = std::bind(&Dispacher::onMessage, _dispacher.get(), std::placeholders::_1, std::placeholders::_2);
                BaseClient::ptr client = lcz_rpc::ClientFactory::create(host.first, host.second);
                client->setMessageCallback(msg_cb);
                client->setCloseCallback([req = _requestor](const BaseConnection::ptr &conn) {
                    req->onDisconnect(conn);
                });
                // client->setConnectionCallback(onConnection);
                client->connect();
                if (!client->connected()) return client;

                BaseClient::ptr existing;
                bool redundant = false;
                {
                    std::unique_lock<std::mutex> lock(_mutex);
                    auto it = _rpc_clients.find(host);
                    if (it != _rpc_clients.end())
                    {
                        redundant = true;
                        existing = it->second;
                    }
                    else
                    {
                        if (_serializer) client->setSerializer(_serializer);
                        _rpc_clients[host] = client;
                    }
                }
                if (redundant)
                {
                    // 锁外关闭冗余连接（shutdown 内含 sleep，避免阻塞其他线程）
                    client->shutdown();
                    return existing;
                }
                return client;
            }
            // 取本次逻辑调用的候选主机（按策略排序、已去重）。
            // 一次逻辑调用只取一次列表，重试时按顺序换 host；直连模式只有一个候选。
            bool getCandidates(const std::string &method, const std::string &key,
                               std::vector<HostDetail> &candidates)
            {
                // LCZ_PROFILE_SELECTION=1 时记录本段耗时（选主机在端到端中占多少）
                profile::SelectionScope selection_scope;
                candidates.clear();
                if (!_enablediscover)
                {
                    candidates.push_back(HostDetail{_direct_host, 0});
                    return true;
                }
                // key 供 SOURCE_HASH/CONSISTENT_HASH 路由
                if (!_discover_client->serviceDiscover(method, candidates, _loadbalance_strategy, key) ||
                    candidates.empty())
                {
                    LCZ_ERROR("服务发现失败");
                    return false;
                }
                return true;
            }
            // 候选 host → 客户端：直连模式复用唯一的长连接，发现模式走连接池
            BaseClient::ptr clientForHost(const HostInfo &host)
            {
                if (!_enablediscover) return _rpc_client;
                return getClient(host);
            }
            // 从连接池获取或创建该 host 的客户端
            BaseClient::ptr getClient(const HostInfo &host)
            {
                {
                    std::unique_lock<std::mutex> lock(_mutex);
                    auto it = _rpc_clients.find(host);
                    if (it != _rpc_clients.end())
                    {
                        return it->second;
                    }
                }
                return newClient(host);
            }
            // 将客户端加入连接池
            void putClient(const HostInfo &host, BaseClient::ptr &client)
            {
                std::unique_lock<std::mutex> lock(_mutex);
                _rpc_clients[host] = client;
            }

        private:
            std::mutex _mutex;
            ISerializer::ptr _serializer;
            bool _enablediscover;
            BaseClient::ptr _rpc_client;
            std::unordered_map<HostInfo, BaseClient::ptr, HostInfoHash> _rpc_clients; // 连接池（长连接），收到 OFFLINE 通知后通过 delClient 回调删除
            Requestor::ptr _requestor;
            ClientDiscover::ptr _discover_client; // 服务发现客户端
            CircuitBreaker::ptr _breaker;         // 熔断器（必须在 _caller 之前声明）
            RpcCaller::ptr _caller;
            Dispacher::ptr _dispacher;
            HostInfo _direct_host;                // 直连模式的目标地址（连接不可用时也要能喂熔断器）
            LoadBalanceStrategy _loadbalance_strategy;//负载均衡策略
            RetryConfig _retry_config;//指数退避重试配置
        };
        // 主题客户端类：复用 Requestor 发送 TopicRequest，接收推送并分发到订阅回调
        class TopicClient
        {
            public:
            using ptr=std::shared_ptr<TopicClient>;
            ~TopicClient() = default;
            TopicClient(const std::string &ip, int port)
            :_requestor(std::make_shared<lcz_rpc::client::Requestor>()),_topicmanager(std::make_shared<TopicManager>(_requestor)),_dispacher(std::make_shared<Dispacher>()){
                //1.对发送请求后接收的响应的处理2.对消息推送请求进行处理3.将dispcher对应的messagecallback设置到rpc_client里面的msgcb
                auto topic_resp=std::bind(&Requestor::onResponse,_requestor.get(),std::placeholders::_1,std::placeholders::_2);
                _dispacher->registerhandler<BaseMessage>(MsgType::RSP_TOPIC,topic_resp);
                auto topicpub_cb=std::bind(&TopicManager::onTopicPublish,_topicmanager.get(),std::placeholders::_1,std::placeholders::_2);
                _dispacher->registerhandler<TopicRequest>(MsgType::REQ_TOPIC,topicpub_cb);
                  
                auto message_cb=std::bind(&Dispacher::onMessage,_dispacher.get(),std::placeholders::_1,std::placeholders::_2);                
                _topic_client=lcz_rpc::ClientFactory::create(ip,port);
                _topic_client->setMessageCallback(message_cb);
                _topic_client->connect();
            }
            // 下面几个封装函数都直接复用 TopicManager，同步等待服务端确认
            // 创建主题
            bool createTopic(const std::string &topic_name) {return _topicmanager->createTopic(_topic_client->connection(),topic_name);}
            // 删除主题
            bool removeTopic( const std::string &topic_name) {return _topicmanager->removeTopic(_topic_client->connection(),topic_name);}
            // 订阅主题，收到推送时调用 cb
            bool subscribeTopic(const std::string &topic_name,
                                const TopicManager::SubCallback &cb,
                                int priority = 0,
                                const std::vector<std::string> &tags = {})
            {
                return _topicmanager->subscribeTopic(_topic_client->connection(),
                                                     topic_name,
                                                     cb,
                                                     priority,
                                                     tags);
            }
            // 取消订阅
            bool cancelTopic( const std::string &topic_name){return _topicmanager->cancelTopic(_topic_client->connection(),topic_name);}
            // 向主题发布消息
            bool publishTopic(const std::string &topic_name,
                              const std::string &msg,
                              TopicForwardStrategy strategy = TopicForwardStrategy::BROADCAST,
                              int fanoutLimit = 0,
                              const std::string &shardKey = "",
                              int priority = 0,
                              const std::vector<std::string> &tags = {},
                              int redundantCount = 0)
            {
                return _topicmanager->publishTopic(_topic_client->connection(),
                                                   topic_name,
                                                   msg,
                                                   strategy,
                                                   fanoutLimit,
                                                   shardKey,
                                                   priority,
                                                   tags,
                                                   redundantCount);
            }
            // 关闭主题客户端连接
            void shutdown(){_topic_client->shutdown();}
            private:
            Requestor::ptr _requestor;
            client::TopicManager::ptr _topicmanager;
            Dispacher::ptr _dispacher;
            BaseClient::ptr _topic_client;

            //TopicClient 仅保留必要的 RPC 功能
        };
    }
} // namespace lcz_rpc
