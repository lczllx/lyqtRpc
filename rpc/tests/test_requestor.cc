// Requestor 单元测试：send 注册 / onResponse 匹配 / onTimeout 超时 / 回调派发
#include <gtest/gtest.h>
#include <memory>
#include <atomic>
#include <barrier>
#include <thread>
#include <chrono>
#include <jsoncpp/json/json.h>
#include "src/client/requestor.hpp"

using lcz_rpc::client::Requestor;
using lcz_rpc::BaseConnection;
using lcz_rpc::BaseMessage;
using lcz_rpc::MessageFactory;
using lcz_rpc::RpcRequest;
using lcz_rpc::RpcResponse;
using lcz_rpc::RespCode;

namespace
{
    // 非 MuduoConnection：Requestor 检测不到 EventLoop，跳过定时器，测试手动驱动 onResponse/onTimeout
    class FakeConnection : public BaseConnection
    {
    public:
        bool send_ok = true;
        bool send(const BaseMessage::ptr &) override { return send_ok; }
        void shutdown() override {}
        bool connected() override { return true; }
        std::string peerAddress() const override { return "10.0.0.1:8080"; }
    };

    BaseMessage::ptr makeRpcRequest(const std::string &rid)
    {
        auto req = MessageFactory::create<RpcRequest>();
        req->setId(rid);
        req->setMethod("add");
        Json::Value p(Json::objectValue);
        p["a"] = 1;
        req->setParams(p);
        return req;
    }
}

// 异步 send 成功注册，onResponse 命中 rid 后 future 就绪并携带响应
TEST(RequestorTest, OnResponseSetsFuture)
{
    Requestor req;
    auto conn = std::make_shared<FakeConnection>();
    auto req_msg = makeRpcRequest("rid-1");

    Requestor::AsyncResponse fut;
    ASSERT_TRUE(req.send(conn, req_msg, fut));

    auto resp = MessageFactory::create<RpcResponse>();
    resp->setId("rid-1");
    resp->setRcode(RespCode::SUCCESS);
    Json::Value result;
    result["x"] = 1;
    resp->setResult(result);
    BaseMessage::ptr r = resp;
    req.onResponse(conn, r);

    ASSERT_EQ(fut.wait_for(std::chrono::seconds(0)), std::future_status::ready);
    EXPECT_EQ(fut.get()->rid(), "rid-1");
}

// 传输层拒绝发送（如 SHM ring 满）：send 立即返回 false，而不是等超时
TEST(RequestorTest, SendFailureReturnsFalseImmediately)
{
    Requestor req;
    auto conn = std::make_shared<FakeConnection>();
    conn->send_ok = false;
    auto req_msg = makeRpcRequest("rid-send-fail");

    auto start = std::chrono::steady_clock::now();
    BaseMessage::ptr resp;
    EXPECT_FALSE(req.send(conn, req_msg, resp, std::chrono::seconds(5)));
    auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - start).count();
    EXPECT_LT(elapsed, 1000);
}

// onResponse 收到未知 rid → 忽略，不崩溃
TEST(RequestorTest, OnResponseUnknownIdIgnored)
{
    Requestor req;
    auto conn = std::make_shared<FakeConnection>();
    auto resp = MessageFactory::create<RpcResponse>();
    resp->setId("no-such-id");
    BaseMessage::ptr r = resp;
    EXPECT_NO_THROW(req.onResponse(conn, r));
}

// onTimeout 命中 rid → future 就绪，响应为 RpcResponse 且 rcode=TIMEOUT
TEST(RequestorTest, OnTimeoutSetsTimeoutResponse)
{
    Requestor req;
    auto conn = std::make_shared<FakeConnection>();
    auto req_msg = makeRpcRequest("rid-2");

    Requestor::AsyncResponse fut;
    ASSERT_TRUE(req.send(conn, req_msg, fut));

    req.onTimeout("rid-2");

    auto got = fut.get();
    auto rpc_resp = std::dynamic_pointer_cast<RpcResponse>(got);
    ASSERT_NE(rpc_resp, nullptr);
    EXPECT_EQ(rpc_resp->rcode(), RespCode::TIMEOUT);
    EXPECT_EQ(got->rid(), "rid-2");
}

// onTimeout 未知 rid → 忽略，不崩溃
TEST(RequestorTest, OnTimeoutUnknownIdIgnored)
{
    Requestor req;
    EXPECT_NO_THROW(req.onTimeout("no-such-id"));
}

// 回调式 send：onResponse 命中后触发回调并携带响应
TEST(RequestorTest, CallbackSendInvokesOnResponse)
{
    Requestor req;
    auto conn = std::make_shared<FakeConnection>();
    auto req_msg = makeRpcRequest("rid-3");

    bool called = false;
    std::string got_rid;
    ASSERT_TRUE(req.send(conn, req_msg, [&](const BaseMessage::ptr &m) {
        called = true;
        got_rid = m->rid();
    }));

    auto resp = MessageFactory::create<RpcResponse>();
    resp->setId("rid-3");
    resp->setRcode(RespCode::SUCCESS);
    Json::Value result;
    result["y"] = 2;
    resp->setResult(result);
    BaseMessage::ptr r = resp;
    req.onResponse(conn, r);

    EXPECT_TRUE(called);
    EXPECT_EQ(got_rid, "rid-3");
}

TEST(RequestorTest, CallbackExpiresOnceAndReleasesState)
{
    auto conn = std::make_shared<FakeConnection>();
    Requestor req;
    int calls = 0;
    for (int i = 0; i < 10000; ++i) {
        auto msg = makeRpcRequest(std::to_string(i));
        ASSERT_TRUE(req.send(conn, msg, [&](const BaseMessage::ptr &) { ++calls; }));
        req.onTimeout(msg->rid());
        req.onResponse(conn, msg);
    }
    EXPECT_EQ(calls, 10000);
    EXPECT_EQ(req.pendingCount(), 0u);
}

TEST(RequestorTest, TransportTimerExpiresCallback)
{
    struct TimedConnection : FakeConnection
    {
        std::function<void()> fire;
        CancelTimer scheduleTimeout(std::chrono::milliseconds, std::function<void()> cb) override
        {
            fire = std::move(cb);
            return {};
        }
    };
    auto conn = std::make_shared<TimedConnection>();
    Requestor req;
    int calls = 0;
    ASSERT_TRUE(req.send(conn, makeRpcRequest("timer"), [&](const BaseMessage::ptr &) { ++calls; }));
    ASSERT_TRUE(conn->fire);
    conn->fire();
    conn->fire();
    EXPECT_EQ(calls, 1);
    EXPECT_EQ(req.pendingCount(), 0u);
}

TEST(RequestorTest, DisconnectOnlyCompletesMatchingConnection)
{
    auto first = std::make_shared<FakeConnection>();
    auto other = std::make_shared<FakeConnection>();
    Requestor req;
    Requestor::AsyncResponse a, b;
    ASSERT_TRUE(req.send(first, makeRpcRequest("a"), a));
    ASSERT_TRUE(req.send(other, makeRpcRequest("b"), b));
    req.onDisconnect(first);
    ASSERT_EQ(a.wait_for(std::chrono::seconds(0)), std::future_status::ready);
    auto msg = std::dynamic_pointer_cast<RpcResponse>(a.get());
    ASSERT_TRUE(msg);
    EXPECT_EQ(msg->rcode(), RespCode::CONNECTION_CLOSED);
    EXPECT_EQ(req.pendingCount(), 1u);
    EXPECT_EQ(b.wait_for(std::chrono::seconds(0)), std::future_status::timeout);
    req.cancel("b");
}

TEST(RequestorTest, DisconnectRacesResponseAndTimeout)
{
    auto conn = std::make_shared<FakeConnection>();
    Requestor req;
    std::atomic<int> calls{0};
    auto response = MessageFactory::create<RpcResponse>();
    response->setId("race");
    BaseMessage::ptr msg = response;
    ASSERT_TRUE(req.send(conn, makeRpcRequest("race"), [&](const BaseMessage::ptr &) {
        EXPECT_EQ(req.pendingCount(), 0u); // 回调内可以再次获取请求表锁
        ++calls;
    }));
    std::barrier gate(3);
    std::jthread close([&] { gate.arrive_and_wait(); req.onDisconnect(conn); });
    std::jthread timer([&] { gate.arrive_and_wait(); req.onTimeout("race"); });
    gate.arrive_and_wait();
    req.onResponse(conn, msg);
    close.join();
    timer.join();
    req.onResponse(conn, msg);
    req.onDisconnect(conn);
    EXPECT_EQ(calls.load(), 1);
    EXPECT_EQ(req.pendingCount(), 0u);
}

TEST(RequestorTest, RejectOverCapacityAndReuseSlot)
{
    auto conn = std::make_shared<FakeConnection>();
    Requestor req(1);
    Requestor::AsyncResponse first, second;
    auto err = lcz_rpc::RpcError::OK;
    ASSERT_TRUE(req.send(conn, makeRpcRequest("a"), first));
    EXPECT_FALSE(req.send(conn, makeRpcRequest("b"), second, std::chrono::seconds(1), &err));
    EXPECT_EQ(err, lcz_rpc::RpcError::BACKOFF);
    req.cancel("a");
    EXPECT_TRUE(req.send(conn, makeRpcRequest("b"), second));
}

TEST(RequestorTest, PendingGaugeTracksCancellation)
{
    auto &g = METRICS_GAUGE("rpc_pending_requests", "Outstanding request IDs", {});
    auto before = g.value();
    auto conn = std::make_shared<FakeConnection>();
    Requestor req;
    Requestor::AsyncResponse result;
    ASSERT_TRUE(req.send(conn, makeRpcRequest("count"), result));
    EXPECT_EQ(g.value(), before + 1);
    req.cancel("count");
    EXPECT_EQ(g.value(), before);
}
