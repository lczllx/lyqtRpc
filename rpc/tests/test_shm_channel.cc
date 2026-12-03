// test_shm_channel.cc — 共享内存 Transport 单测
// 总测什么：create/open 生命周期、单帧读写往返、双通道不串扰、
//           跳过帧边界 wrap、大消息、空读返回 false、反复销毁重建不残留、
//           零拷贝读视图（pin/release、生产者不覆盖、帧头损坏拒绝前进/不空转）、
//           预留/提交、通知职责、RAII FrameLease（析构/双 release/move/异常）。
// 不测什么：跨进程 / 多线程内存序（见 test_shm_memory_order.cc），
//           真实进程崩溃 / 半写 / 满环 BACKOFF / notify 丢失（见 test_shm_fault.cc）。

#include <gtest/gtest.h>
#include <cstring>
#include <ctime>
#include <memory>
#include <sys/socket.h>
#include <sys/un.h>
#include <sys/eventfd.h>
#include <fcntl.h>
#include <thread>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <mutex>
#include <stdexcept>

#include "src/general/shm_channel.hpp"
#include "src/server/shm_server.hpp"
#include "src/server/shm_server_proto.hpp"
#include "src/client/shm_client.hpp"
#include "src/general/shm_connection.hpp"
#include "src/general/message.hpp"

using lcz_rpc::ShmChannel;
using lcz_rpc::MsgType;

class ShmChannelTest : public ::testing::Test {
protected:
    void SetUp() override {
        shm_unlink("/test_shm_gtest");
        shm_unlink("/lcz_shm_test");
    }
    void TearDown() override {
        shm_unlink("/test_shm_gtest");
        shm_unlink("/lcz_shm_test");
    }
};

// 1. 生命周期

// create + destroy：共享内存文件在 /dev/shm 下创建和销毁
TEST_F(ShmChannelTest, CreateAndDestroy) {
    ShmChannel ch;
    ASSERT_TRUE(ch.create("/test_shm_gtest", 1024, 1024));
    EXPECT_TRUE(ch.is_open());
    ch.destroy();
    EXPECT_FALSE(ch.is_open());
    // 确认文件已删除
    int fd = shm_open("/test_shm_gtest", O_RDWR, 0);
    EXPECT_LT(fd, 0);
}

// open 不存在的文件 → 返回 false
TEST_F(ShmChannelTest, OpenNonExistent) {
    ShmChannel ch;
    EXPECT_FALSE(ch.open("/test_shm_gtest_nonexistent"));
}

// 重复 create 同一个名字 → 第二次失败（O_EXCL）
TEST_F(ShmChannelTest, DoubleCreateFails) {
    ShmChannel ch1, ch2;
    ASSERT_TRUE(ch1.create("/test_shm_gtest", 1024, 1024));
    EXPECT_FALSE(ch2.create("/test_shm_gtest", 1024, 1024)); // 防多 Server
    ch1.destroy();
}

// 创建者已退出的残留段：create 回收后重建，而不是永久失败
TEST_F(ShmChannelTest, StaleSegmentWithDeadCreatorIsReclaimed) {
    const char *name = "/test_shm_stale";
    shm_unlink(name);
    const size_t total = lcz_rpc::SHM_CTRL_SIZE + 64 + 64;

    int fd = shm_open(name, O_CREAT | O_RDWR | O_EXCL, S_IRUSR | S_IWUSR);
    ASSERT_GE(fd, 0);
    ASSERT_EQ(ftruncate(fd, total), 0);
    void *addr = mmap(nullptr, total, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    ASSERT_NE(addr, MAP_FAILED);
    auto *ctrl = new (addr) lcz_rpc::ShmControl();
    ctrl->creator_pid.store(INT32_MAX); // 不存在的 pid
    ctrl->magic.store(lcz_rpc::SHM_MAGIC);
    ctrl->version.store(lcz_rpc::SHM_VERSION);
    ctrl->ready.store(true, std::memory_order_release);
    munmap(addr, total);
    close(fd);

    ShmChannel ch;
    ASSERT_TRUE(ch.create(name, 64, 64));
    ASSERT_TRUE(ch.write_request("reclaimed", MsgType::REQ_RPC_PROTO));
    std::string out; MsgType t;
    ASSERT_TRUE(ch.read_request(out, t));
    EXPECT_EQ(out, "reclaimed");

    ch.destroy();
    shm_unlink(name);
}

// 旧格式残留（没有 pid 字段，magic/version 为 0）：ready 后布局不兼容，同样回收
TEST_F(ShmChannelTest, OldFormatSegmentIsReclaimed) {
    const char *name = "/test_shm_old_format";
    shm_unlink(name);
    const size_t total = lcz_rpc::SHM_CTRL_SIZE + 64 + 64;

    int fd = shm_open(name, O_CREAT | O_RDWR | O_EXCL, S_IRUSR | S_IWUSR);
    ASSERT_GE(fd, 0);
    ASSERT_EQ(ftruncate(fd, total), 0);
    void *addr = mmap(nullptr, total, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    ASSERT_NE(addr, MAP_FAILED);
    auto *ctrl = new (addr) lcz_rpc::ShmControl();
    ctrl->ready.store(true, std::memory_order_release); // pid/magic/version 保持 0
    munmap(addr, total);
    close(fd);

    ShmChannel ch;
    ASSERT_TRUE(ch.create(name, 64, 64));
    ch.destroy();
    shm_unlink(name);
}

// 残留段 ready=true 但魔数不对：open 拒绝，不按错误布局解析
TEST_F(ShmChannelTest, OpenRejectsInvalidMagic) {
    const char *name = "/test_shm_bad_magic";
    shm_unlink(name);
    const size_t total = lcz_rpc::SHM_CTRL_SIZE + 64 + 64;

    int fd = shm_open(name, O_CREAT | O_RDWR | O_EXCL, S_IRUSR | S_IWUSR);
    ASSERT_GE(fd, 0);
    ASSERT_EQ(ftruncate(fd, total), 0);
    void *addr = mmap(nullptr, total, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    ASSERT_NE(addr, MAP_FAILED);
    auto *ctrl = new (addr) lcz_rpc::ShmControl();
    ctrl->creator_pid.store(1);
    ctrl->req_channel.data_size = 64;
    ctrl->resp_channel.data_size = 64;
    ctrl->ready.store(true, std::memory_order_release); // magic/version 保持 0
    munmap(addr, total);
    close(fd);

    ShmChannel ch;
    EXPECT_FALSE(ch.open(name));
    shm_unlink(name);
}

// 版本不匹配同样拒绝
TEST_F(ShmChannelTest, OpenRejectsVersionMismatch) {
    const char *name = "/test_shm_bad_version";
    shm_unlink(name);
    const size_t total = lcz_rpc::SHM_CTRL_SIZE + 64 + 64;

    int fd = shm_open(name, O_CREAT | O_RDWR | O_EXCL, S_IRUSR | S_IWUSR);
    ASSERT_GE(fd, 0);
    ASSERT_EQ(ftruncate(fd, total), 0);
    void *addr = mmap(nullptr, total, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    ASSERT_NE(addr, MAP_FAILED);
    auto *ctrl = new (addr) lcz_rpc::ShmControl();
    ctrl->magic.store(lcz_rpc::SHM_MAGIC);
    ctrl->version.store(lcz_rpc::SHM_VERSION + 1);
    ctrl->req_channel.data_size = 64;
    ctrl->resp_channel.data_size = 64;
    ctrl->ready.store(true, std::memory_order_release);
    munmap(addr, total);
    close(fd);

    ShmChannel ch;
    EXPECT_FALSE(ch.open(name));
    shm_unlink(name);
}

// 创建者迟迟不 ready：open 超时返回，而不是永久自旋
TEST_F(ShmChannelTest, OpenTimesOutWhenNotReady) {
    const char *name = "/test_shm_not_ready";
    shm_unlink(name);
    const size_t total = lcz_rpc::SHM_CTRL_SIZE + 64 + 64;

    int fd = shm_open(name, O_CREAT | O_RDWR | O_EXCL, S_IRUSR | S_IWUSR);
    ASSERT_GE(fd, 0);
    ASSERT_EQ(ftruncate(fd, total), 0);
    void *addr = mmap(nullptr, total, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    ASSERT_NE(addr, MAP_FAILED);
    auto *ctrl = new (addr) lcz_rpc::ShmControl();
    ctrl->creator_pid.store(static_cast<int32_t>(getpid()));
    ctrl->magic.store(lcz_rpc::SHM_MAGIC);
    ctrl->version.store(lcz_rpc::SHM_VERSION);
    ctrl->req_channel.data_size = 64;
    ctrl->resp_channel.data_size = 64;
    // ready 保持 false，模拟创建者初始化中途死亡
    munmap(addr, total);
    close(fd);

    ShmChannel ch;
    auto start = std::chrono::steady_clock::now();
    EXPECT_FALSE(ch.open(name, 50));
    auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - start).count();
    EXPECT_LT(elapsed, 1000);

    shm_unlink(name);
}

// 重复 open 同一个通道 → 第二次失败（_addr 已非空）
TEST_F(ShmChannelTest, DoubleOpenFails) {
    ShmChannel ch1, ch2;
    ASSERT_TRUE(ch1.create("/test_shm_gtest", 1024, 1024));
    ASSERT_TRUE(ch2.open("/test_shm_gtest"));
    EXPECT_FALSE(ch2.open("/test_shm_gtest"));
    ch1.destroy();
    ch2.destroy();
}

// 2. 单帧读写往返

// 写一帧 → 同一进程读回 → 数据一致
TEST_F(ShmChannelTest, SingleFrameRoundtrip) {
    ShmChannel ch;
    ASSERT_TRUE(ch.create("/test_shm_gtest", 4096, 4096));

    std::string msg = "hello shared memory";
    ASSERT_TRUE(ch.write_request(msg, MsgType::REQ_RPC_PROTO));

    std::string out; MsgType type;
    ASSERT_TRUE(ch.read_request(out, type));
    EXPECT_EQ(out, msg);
    EXPECT_EQ(type, MsgType::REQ_RPC_PROTO);

    ch.destroy();
}

// 请求 + 响应两个方向各写各读，互不串扰
TEST_F(ShmChannelTest, DualChannelNoCrossTalk) {
    ShmChannel ch;
    ASSERT_TRUE(ch.create("/test_shm_gtest", 4096, 4096));

    ASSERT_TRUE(ch.write_request("req1", MsgType::REQ_RPC_PROTO));
    ASSERT_TRUE(ch.write_response("resp1", MsgType::RSP_RPC_PROTO));

    std::string body; MsgType t;

    ASSERT_TRUE(ch.read_request(body, t));
    EXPECT_EQ(body, "req1");
    EXPECT_EQ(t, MsgType::REQ_RPC_PROTO);

    ASSERT_TRUE(ch.read_response(body, t));
    EXPECT_EQ(body, "resp1");
    EXPECT_EQ(t, MsgType::RSP_RPC_PROTO);

    ch.destroy();
}

// 空读返回 false（不阻塞）
TEST_F(ShmChannelTest, ReadEmptyReturnsFalse) {
    ShmChannel ch;
    ASSERT_TRUE(ch.create("/test_shm_gtest", 4096, 4096));

    std::string body; MsgType t;
    EXPECT_FALSE(ch.read_request(body, t));
    EXPECT_FALSE(ch.read_response(body, t));

    ch.destroy();
}

// 3. 跳过帧边界：消息正好卡在 buffer 尾部

// buffer 很小，故意用一个填满大部分空间的负载，再写一帧触发 skip
TEST_F(ShmChannelTest, WrapAroundWithSkipFrame) {
    // 控制区 4KB + 请求区 64B + 响应区 64B（极小，方便触发 wrap）
    static const size_t REQ_SIZE = 64;
    ShmChannel ch;
    ASSERT_TRUE(ch.create("/test_shm_gtest", REQ_SIZE, 64));

    // 先写一帧占位但不消费 → read_idx 停在 0
    std::string aligner(REQ_SIZE - 8 - 4, 'A');  // 尽量占满 64B，留 4B 给跳过帧
    ASSERT_TRUE(ch.write_request(aligner, MsgType::REQ_RPC_PROTO));

    // 消费掉
    std::string tmp; MsgType t;
    ASSERT_TRUE(ch.read_request(tmp, t));

    // 现在 write_idx 应该在 buffer 末尾附近。再写一帧正常长度 →
    // 应该触发跳过帧并正常写入
    ASSERT_TRUE(ch.write_request("wrap_test", MsgType::REQ_RPC_PROTO));
    ASSERT_TRUE(ch.read_request(tmp, t));
    EXPECT_EQ(tmp, "wrap_test");

    ch.destroy();
}

// 尾部只剩 1–3 字节：生产者写不下完整 4B 跳过标记，只清零残尾。
// 消费者必须跳过残尾，不能按 4B 读 frame_len（请求方向会读进响应区）
TEST_F(ShmChannelTest, PartialSkipFrameAtTailRequest) {
    static const size_t SZ = 64;
    for (size_t tail = 1; tail <= 3; ++tail) {
        SCOPED_TRACE(tail);
        std::string name = "/test_shm_partial_req_" + std::to_string(tail);
        shm_unlink(name.c_str());

        ShmChannel ch;
        ASSERT_TRUE(ch.create(name, SZ, SZ));

        // 响应区写入非零数据：旧实现越界读到它，会把垃圾当 frame_len
        ASSERT_TRUE(ch.write_response("XYZ", MsgType::RSP_RPC_PROTO));

        // frame_len = SZ - tail → write_idx 停在尾部剩 tail 字节处
        std::string aligner(SZ - 8 - tail, 'A');
        ASSERT_TRUE(ch.write_request(aligner, MsgType::REQ_RPC_PROTO));
        std::string tmp; MsgType t;
        ASSERT_TRUE(ch.read_request(tmp, t));

        // 触发 wrap：生产者写部分跳过标记，再从头部写新帧
        ASSERT_TRUE(ch.write_request("x", MsgType::REQ_RPC_PROTO));
        ASSERT_TRUE(ch.read_request(tmp, t));
        EXPECT_EQ(tmp, "x");
        EXPECT_EQ(t, MsgType::REQ_RPC_PROTO);

        ch.destroy();
        shm_unlink(name.c_str());
    }
}

// 响应方向同理：总大小 8192 时响应区末尾正好是页边界，
// 按 4B 越界读会跨进未映射页（SIGSEGV）
TEST_F(ShmChannelTest, PartialSkipFrameAtTailResponse) {
    static const size_t SZ = 2048; // 4096 + 2048 + 2048 = 8192
    shm_unlink("/test_shm_partial_resp");

    ShmChannel ch;
    ASSERT_TRUE(ch.create("/test_shm_partial_resp", SZ, SZ));

    std::string aligner(SZ - 8 - 1, 'A'); // frame_len = SZ - 1，尾巴剩 1 字节
    ASSERT_TRUE(ch.write_response(aligner, MsgType::RSP_RPC_PROTO));
    std::string tmp; MsgType t;
    ASSERT_TRUE(ch.read_response(tmp, t));

    ASSERT_TRUE(ch.write_response("x", MsgType::RSP_RPC_PROTO));
    ASSERT_TRUE(ch.read_response(tmp, t));
    EXPECT_EQ(tmp, "x");
    EXPECT_EQ(t, MsgType::RSP_RPC_PROTO);

    ch.destroy();
    shm_unlink("/test_shm_partial_resp");
}

// 4. 边界条件

// body 为空串 → 帧头 8 字节 + 空 body
TEST_F(ShmChannelTest, EmptyBody) {
    ShmChannel ch;
    ASSERT_TRUE(ch.create("/test_shm_gtest", 4096, 4096));
    ASSERT_TRUE(ch.write_request("", MsgType::REQ_RPC_PROTO));

    std::string out; MsgType t;
    ASSERT_TRUE(ch.read_request(out, t));
    EXPECT_EQ(out, "");
    EXPECT_EQ(t, MsgType::REQ_RPC_PROTO);
    ch.destroy();
}

// 多条消息按序读出不乱
TEST_F(ShmChannelTest, MultipleFramesOrdered) {
    ShmChannel ch;
    ASSERT_TRUE(ch.create("/test_shm_gtest", 4096, 4096));

    for (int i = 0; i < 10; ++i) {
        ASSERT_TRUE(ch.write_request(std::to_string(i), MsgType::REQ_RPC_PROTO));
    }
    for (int i = 0; i < 10; ++i) {
        std::string out; MsgType t;
        ASSERT_TRUE(ch.read_request(out, t));
        EXPECT_EQ(out, std::to_string(i));
    }
    ch.destroy();
}

// 5. 单进程 Server/Client 模拟

// 同一进程内 create + open 两个 ShmChannel → 模拟跨进程读写
TEST_F(ShmChannelTest, SimulatedCrossProcess) {
    ShmChannel server, client;
    ASSERT_TRUE(server.create("/test_shm_gtest", 1024 * 1024, 1024 * 1024));
    ASSERT_TRUE(client.open("/test_shm_gtest"));

    // Client → Server（请求方向）
    ASSERT_TRUE(client.write_request("req_from_client", MsgType::REQ_RPC_PROTO));
    std::string body; MsgType t;
    ASSERT_TRUE(server.read_request(body, t));
    EXPECT_EQ(body, "req_from_client");

    // Server → Client（响应方向）
    ASSERT_TRUE(server.write_response("resp_from_server", MsgType::RSP_RPC_PROTO));
    ASSERT_TRUE(client.read_response(body, t));
    EXPECT_EQ(body, "resp_from_server");

    server.destroy();
}

// 6. ShmConnection：虚拟连接句柄

// send() 将消息转发到注入的 _sender 回调，并把回调结果原样返回
TEST_F(ShmChannelTest, ShmConnectionSendDelegates) {
    lcz_rpc::ShmConnection conn;
    bool called = false;
    bool send_ok = true;
    conn.setSender([&](const lcz_rpc::BaseMessage::ptr&) { called = true; return send_ok; });

    // 构造一个最简单的消息
    auto msg = lcz_rpc::MessageFactory::create(lcz_rpc::MsgType::REQ_RPC);
    EXPECT_TRUE(conn.send(msg));
    EXPECT_TRUE(called);

    // 底层写失败必须冒泡，调用方才能 fail fast
    send_ok = false;
    EXPECT_FALSE(conn.send(msg));
}

// 新建连接默认存活；传输层标记断开后 connected() 立即变 false
TEST_F(ShmChannelTest, ShmConnectionTracksLiveness) {
    lcz_rpc::ShmConnection conn;
    EXPECT_TRUE(conn.connected());
    conn.markDead();
    EXPECT_FALSE(conn.connected());
}

// 创建者就是本进程：peerAlive() 为 true
TEST_F(ShmChannelTest, PeerAliveForOwnSegment) {
    const char *name = "/test_shm_peer_alive";
    shm_unlink(name);
    ShmChannel ch;
    ASSERT_TRUE(ch.create(name, 64, 64));
    EXPECT_TRUE(ch.peerAlive());
    ch.destroy();
}

// 创建者进程已不存在（kill(pid,0)=ESRCH）：peerAlive() 为 false
TEST_F(ShmChannelTest, PeerGoneWhenCreatorPidDead) {
    const char *name = "/test_shm_peer_dead";
    shm_unlink(name);
    const size_t total = lcz_rpc::SHM_CTRL_SIZE + 64 + 64;
    int fd = shm_open(name, O_CREAT | O_RDWR | O_EXCL, S_IRUSR | S_IWUSR);
    ASSERT_GE(fd, 0);
    ASSERT_EQ(ftruncate(fd, total), 0);
    void *addr = mmap(nullptr, total, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    ASSERT_NE(addr, MAP_FAILED);
    auto *ctrl = new (addr) lcz_rpc::ShmControl();
    ctrl->magic.store(lcz_rpc::SHM_MAGIC);
    ctrl->version.store(lcz_rpc::SHM_VERSION);
    ctrl->creator_pid.store(INT32_MAX); // 不存在的 pid
    ctrl->req_channel.data_size = 64;
    ctrl->resp_channel.data_size = 64;
    ctrl->ready.store(true, std::memory_order_release);
    munmap(addr, total);
    close(fd);

    ShmChannel ch;
    ASSERT_TRUE(ch.open(name));
    EXPECT_FALSE(ch.peerAlive());
    ch.destroy();
    shm_unlink(name);
}

// 创建者 destroy() 后 ready 被撤掉：已打开的对端立即看到断连
TEST_F(ShmChannelTest, PeerGoneAfterCreatorDestroy) {
    const char *name = "/test_shm_peer_destroy";
    shm_unlink(name);
    ShmChannel server, client;
    ASSERT_TRUE(server.create(name, 64, 64));
    ASSERT_TRUE(client.open(name));
    EXPECT_TRUE(client.peerAlive());

    server.destroy();
    EXPECT_FALSE(client.peerAlive());
    client.destroy();
}

// peerAddress() 返回 shm:// 前缀的标识符
TEST_F(ShmChannelTest, ShmConnectionPeerAddress) {
    lcz_rpc::ShmConnection conn;
    conn.setName("test_conn");
    EXPECT_EQ(conn.peerAddress(), "shm://test_conn");
}

// 7. ShmServer / ShmClient：完整 RPC 往返

// Server start + Client connect → send 请求 → Server 处理 → 回响应 → Client 收到
TEST_F(ShmChannelTest, ServerClientRoundtrip) {
    lcz_rpc::ShmServer server("lcz_shm_test_notify", "lcz_shm_test", 1024*1024, 1024*1024, 16, 1);

    bool handled = false;
    std::mutex mtx;
    std::condition_variable cv;
    int result = 0;
    bool got_response = false;

    server.setMessageCallback([&](const lcz_rpc::BaseConnection::ptr& conn,
                                   lcz_rpc::BaseMessage::ptr& msg) {
        auto req = std::dynamic_pointer_cast<lcz_rpc::RpcRequest>(msg);
        ASSERT_NE(req, nullptr);
        EXPECT_EQ(req->method(), "add");

        int r = req->params()["num1"].asInt() + req->params()["num2"].asInt();
        auto resp = lcz_rpc::MessageFactory::create<lcz_rpc::RpcResponse>();
        resp->setId(req->rid());
        resp->setMsgType(lcz_rpc::MsgType::RSP_RPC);
        resp->setRcode(lcz_rpc::RespCode::SUCCESS);
        resp->setResult(r);
        conn->send(resp);
        {
            std::lock_guard<std::mutex> lk(mtx);
            handled = true;
        }
    });

    // 后台线程跑 server（start 阻塞在 epoll 事件循环）
    std::thread server_thread([&]() { server.start(); });
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    // Client 连接（后台 epoll 线程自动收响应）
    lcz_rpc::ShmClient client("lcz_shm_test_notify");
    client.setMessageCallback([&](const lcz_rpc::BaseConnection::ptr&,
                                   lcz_rpc::BaseMessage::ptr& msg) {
        auto resp = std::dynamic_pointer_cast<lcz_rpc::RpcResponse>(msg);
        if (resp && resp->rcode() == lcz_rpc::RespCode::SUCCESS) {
            std::lock_guard<std::mutex> lk(mtx);
            result = resp->result().asInt();
            got_response = true;
            cv.notify_one();
        }
    });
    client.connect();
    ASSERT_TRUE(client.connected());

    // 发请求
    auto req = lcz_rpc::MessageFactory::create<lcz_rpc::RpcRequest>();
    req->setId("test-001");
    req->setMsgType(lcz_rpc::MsgType::REQ_RPC);
    req->setMethod("add");
    Json::Value params;
    params["num1"] = 10;
    params["num2"] = 20;
    req->setParams(params);
    ASSERT_TRUE(client.send(req));

    // 等 Client 后台线程收到响应
    {
        std::unique_lock<std::mutex> lk(mtx);
        // wait_for 走 pthread_cond_clockwait，TSan 未拦截该调用，会误报互斥量未释放；
        // 用 system_clock 的 wait_until 走 pthread_cond_timedwait。
        EXPECT_TRUE(cv.wait_until(lk, std::chrono::system_clock::now() + std::chrono::seconds(2),
                                  [&]{ return got_response; }));
        EXPECT_EQ(result, 30);
        EXPECT_TRUE(handled);
    }

    server.stop();
    server_thread.join();
}

// Server 退出后，Client 后台线程在 500ms 轮询里发现创建者消失并把连接标死
TEST_F(ShmChannelTest, ClientMarksDeadAfterServerDestroyed) {
    auto server = std::make_unique<lcz_rpc::ShmServer>(
        "lcz_shm_test_notify_gone", "lcz_shm_test_gone", 1024*1024, 1024*1024, 16, 1);
    server->setMessageCallback([](const lcz_rpc::BaseConnection::ptr&, lcz_rpc::BaseMessage::ptr&) {});
    std::thread server_thread([&]() { server->start(); });
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    lcz_rpc::ShmClient client("lcz_shm_test_notify_gone");
    client.connect();
    ASSERT_TRUE(client.connected());

    server->stop();
    server_thread.join();
    server.reset(); // 析构里 destroy 所有通道：ready 置 false

    bool dead = false;
    for (int i = 0; i < 30 && !dead; ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
        dead = !client.connected();
    }
    EXPECT_TRUE(dead);
}

// 通知丢失时不依赖下一次通知：Server 在 500ms 超时轮询里也会排空 ring buffer
TEST_F(ShmChannelTest, ServerDrainsWithoutNotify) {
    lcz_rpc::ShmServer server("lcz_shm_test_notify_lost", "lcz_shm_test_lost",
                              1024*1024, 1024*1024, 16, 1);
    std::mutex mtx;
    std::condition_variable cv;
    bool handled = false;
    server.setMessageCallback([&](const lcz_rpc::BaseConnection::ptr&,
                                  lcz_rpc::BaseMessage::ptr&) {
        std::lock_guard<std::mutex> lk(mtx);
        handled = true;
        cv.notify_one();
    });
    std::thread server_thread([&]() { server.start(); });
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    // 手工握手拿到通道，但把 notify fd 置 -1：写请求时无法唤醒 Server
    int conn_fd = socket(AF_UNIX, SOCK_STREAM, 0);
    ASSERT_GE(conn_fd, 0);
    struct sockaddr_un addr = {};
    addr.sun_family = AF_UNIX;
    strncpy(addr.sun_path, "lcz_shm_test_notify_lost", sizeof(addr.sun_path) - 1);
    ASSERT_EQ(::connect(conn_fd, reinterpret_cast<struct sockaddr *>(&addr), sizeof(addr)), 0);
    int req_fd = -1, resp_fd = -1;
    std::string shm_name;
    ASSERT_TRUE(ShmChannel::handshake_client(conn_fd, req_fd, resp_fd, shm_name));
    // conn_fd 保持打开：它是会话存活通道，关闭会让 Server 立刻回收本会话
    // （本用例要验证的是「通知丢失时靠 500ms 超时兜底」，会话必须活着）。

    ShmChannel ch;
    ASSERT_TRUE(ch.open(shm_name));
    // 不把 eventfd 交给 channel：write_request 内部的 notify 变成空操作，
    // 模拟通知丢失；Server 仍应靠 500ms 超时兜底排空。
    ch.set_req_notify_fd(-1);
    ch.set_resp_notify_fd(-1);
    close(req_fd);
    close(resp_fd);

    auto req = lcz_rpc::MessageFactory::create<lcz_rpc::RpcRequest>();
    req->setId("lost-notify-1");
    req->setMethod("add");
    Json::Value params;
    params["num1"] = 1;
    params["num2"] = 2;
    req->setParams(params);
    ASSERT_TRUE(ch.write_request(req->serialize(), lcz_rpc::MsgType::REQ_RPC));

    {
        std::unique_lock<std::mutex> lk(mtx);
        EXPECT_TRUE(cv.wait_until(lk, std::chrono::system_clock::now() + std::chrono::seconds(3),
                                  [&] { return handled; }));
    }

    ch.destroy();
    server.stop();
    server_thread.join();
    close(conn_fd);
}

// 背压：ring 满时有界等待，而不是空转 3 次立即失败

// 满环 + 有等待预算：必须真的等到预算耗尽才失败（旧实现是 3 次空转，几乎立即返回）
TEST_F(ShmChannelTest, FullRingWaitsBudgetBeforeFailing) {
    ShmChannel ch;
    ASSERT_TRUE(ch.create("/test_shm_gtest", 1024, 1024));
    std::string big(900, 'a'); // frame_len = 908，剩余 116B 放不下第二帧
    ASSERT_TRUE(ch.write_request(big, MsgType::REQ_RPC_PROTO, 0));

    auto t0 = std::chrono::steady_clock::now();
    EXPECT_FALSE(ch.write_request(big, MsgType::REQ_RPC_PROTO, 60));
    auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
                       std::chrono::steady_clock::now() - t0).count();
    EXPECT_GE(elapsed, 50); // 预算 60ms，留 10ms 调度余量
    ch.destroy();
}

// 满环等待必须让出 CPU：yield 之后转入睡眠，而不是忙等烧核。
// 同时覆盖「wrap 写跳过帧后仍然放不下」的分支（旧实现死赋值 contig = r % ds 所在处）。
TEST_F(ShmChannelTest, FullRingWaitYieldsCpu) {
    ShmChannel ch;
    ASSERT_TRUE(ch.create("/test_shm_gtest", 64, 64));

    // [0,8) 空 body 帧；[8,56) 40B body 帧；消费第一帧后 r=8、w=56。
    // 再写 9B 帧：总空闲 16B 够，但尾部连续只有 8B —— 写跳过帧后仍放不下。
    ASSERT_TRUE(ch.write_request("", MsgType::REQ_RPC_PROTO, 0));
    std::string big(40, 'a');
    ASSERT_TRUE(ch.write_request(big, MsgType::REQ_RPC_PROTO, 0));
    std::string body;
    MsgType type;
    ASSERT_TRUE(ch.read_request(body, type));
    EXPECT_TRUE(body.empty());

    struct timespec cpu_begin, cpu_end;
    ASSERT_EQ(clock_gettime(CLOCK_THREAD_CPUTIME_ID, &cpu_begin), 0);
    auto wall_begin = std::chrono::steady_clock::now();

    EXPECT_FALSE(ch.write_request("x", MsgType::REQ_RPC_PROTO, 50));

    auto wall_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                       std::chrono::steady_clock::now() - wall_begin).count();
    ASSERT_EQ(clock_gettime(CLOCK_THREAD_CPUTIME_ID, &cpu_end), 0);
    long cpu_ms = static_cast<long>(cpu_end.tv_sec - cpu_begin.tv_sec) * 1000 +
                  static_cast<long>(cpu_end.tv_nsec - cpu_begin.tv_nsec) / 1000000;

    EXPECT_GE(wall_ms, 40);         // 确实等满了预算
    EXPECT_LT(cpu_ms * 2, wall_ms); // 让出 CPU；忙等会接近 1:1

    // 等待失败后 ring 仍可用
    ASSERT_TRUE(ch.read_request(body, type));
    EXPECT_EQ(body, big);
    ASSERT_TRUE(ch.write_request("x", MsgType::REQ_RPC_PROTO, 0));
    ch.destroy();
}

// 预算为 0 时保持快速失败（服务端响应方向用这种模式，避免拖住 worker）
TEST_F(ShmChannelTest, FullRingZeroWaitFailsFast) {
    ShmChannel ch;
    ASSERT_TRUE(ch.create("/test_shm_gtest", 1024, 1024));
    std::string big(900, 'a');
    ASSERT_TRUE(ch.write_request(big, MsgType::REQ_RPC_PROTO, 0));

    auto t0 = std::chrono::steady_clock::now();
    EXPECT_FALSE(ch.write_request(big, MsgType::REQ_RPC_PROTO, 0));
    auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
                       std::chrono::steady_clock::now() - t0).count();
    EXPECT_LT(elapsed, 50);
    ch.destroy();
}

// 等待期间消费者腾出空间：写入应当成功，而不是像旧实现那样直接丢掉
TEST_F(ShmChannelTest, WaitingProducerSucceedsAfterConsumerDrains) {
    ShmChannel ch;
    ASSERT_TRUE(ch.create("/test_shm_gtest", 1024, 1024));
    // 1018B 帧占满 1024B 环形区，连 12B 小帧都放不下，才能逼出生等待
    std::string big(1010, 'a');
    ASSERT_TRUE(ch.write_request(big, MsgType::REQ_RPC_PROTO, 0));

    std::jthread consumer([&ch] {
        std::this_thread::sleep_for(std::chrono::milliseconds(40));
        std::string body;
        MsgType type;
        ch.read_request(body, type);
    });

    auto t0 = std::chrono::steady_clock::now();
    EXPECT_TRUE(ch.write_request("next", MsgType::REQ_RPC_PROTO, 500));
    auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
                       std::chrono::steady_clock::now() - t0).count();
    EXPECT_GE(elapsed, 30); // 确实等到了消费者，而不是一次就写进去
    consumer.join();
    ch.destroy();
}

// 单帧超过 ring 容量：立即失败，不能把配置错误伪装成「等了预算才超时」
TEST_F(ShmChannelTest, OversizeFrameFailsImmediately) {
    ShmChannel ch;
    ASSERT_TRUE(ch.create("/test_shm_gtest", 1024, 1024));
    std::string huge(2000, 'x');

    auto t0 = std::chrono::steady_clock::now();
    EXPECT_FALSE(ch.write_request(huge, MsgType::REQ_RPC_PROTO, 1000));
    auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
                       std::chrono::steady_clock::now() - t0).count();
    EXPECT_LT(elapsed, 100); // 预算 1s，但装不下应立即返回

    // 失败后 ring 仍可用
    ASSERT_TRUE(ch.write_request("ok", MsgType::REQ_RPC_PROTO, 0));
    std::string body;
    MsgType type;
    ASSERT_TRUE(ch.read_request(body, type));
    EXPECT_EQ(body, "ok");
    ch.destroy();
}

// 8. 零拷贝读视图：body 指向 ring、release 前 read_idx 不前进

// 视图内容与类型正确；未 release 时不能读到下一帧，release 后正常
TEST_F(ShmChannelTest, ReadViewRoundtripAndRelease) {
    ShmChannel ch;
    ASSERT_TRUE(ch.create("/test_shm_gtest", 4096, 4096));

    ASSERT_TRUE(ch.write_request("view body", MsgType::REQ_RPC_PROTO));
    ShmChannel::FrameView view;
    ASSERT_TRUE(ch.read_request_view(view));
    EXPECT_EQ(view.type, MsgType::REQ_RPC_PROTO);
    EXPECT_EQ(view.body_view(), "view body");
    EXPECT_FALSE(ch.read_request_view(view)); // 上一帧未释放，不能越过它

    ch.release_request_view();
    EXPECT_FALSE(ch.read_request_view(view)); // 已消费且 ring 空
    ch.destroy();
}

// 多帧顺序：读一帧 → 释放 → 读下一帧
TEST_F(ShmChannelTest, ReadViewFramesInOrder) {
    ShmChannel ch;
    ASSERT_TRUE(ch.create("/test_shm_gtest", 4096, 4096));
    ASSERT_TRUE(ch.write_request("first", MsgType::REQ_RPC_PROTO));
    ASSERT_TRUE(ch.write_request("second", MsgType::REQ_RPC_PROTO));

    ShmChannel::FrameView view;
    ASSERT_TRUE(ch.read_request_view(view));
    EXPECT_EQ(view.body_view(), "first");
    ch.release_request_view();
    ASSERT_TRUE(ch.read_request_view(view));
    EXPECT_EQ(view.body_view(), "second");
    ch.release_request_view();
    EXPECT_FALSE(ch.read_request_view(view));

    ch.destroy();
}

// 未释放的视图把 ring 空间钉住：生产者只能写到 write_idx 之后，
// 空间不够时写失败，而不是覆盖正在被读的帧
TEST_F(ShmChannelTest, PinnedViewBlocksProducerReuse) {
    ShmChannel ch;
    ASSERT_TRUE(ch.create("/test_shm_gtest", 64, 64));
    const std::string a(24, 'A'); // frame_len = 32
    const std::string b(24, 'B');
    const std::string c(24, 'C');

    ASSERT_TRUE(ch.write_request(a, MsgType::REQ_RPC_PROTO)); // 占 [0,32)
    ShmChannel::FrameView view;
    ASSERT_TRUE(ch.read_request_view(view));
    EXPECT_EQ(view.body_view(), a);

    // read_idx 仍为 0，w=32：第二帧占满剩余 32B，第三帧必然写不下
    ASSERT_TRUE(ch.write_request(b, MsgType::REQ_RPC_PROTO));
    EXPECT_FALSE(ch.write_request(c, MsgType::REQ_RPC_PROTO, 0));
    EXPECT_EQ(view.body_view(), a); // 被 pin 的帧没有被踩

    ch.release_request_view();
    ASSERT_TRUE(ch.write_request(c, MsgType::REQ_RPC_PROTO, 0)); // 空间回来了
    ch.destroy();
}

// 视图 API 同样要跳过整段/残尾跳过帧
TEST_F(ShmChannelTest, ReadViewSkipsTailAndWraps) {
    static const size_t SZ = 64;
    ShmChannel ch;
    ASSERT_TRUE(ch.create("/test_shm_gtest", SZ, SZ));

    // frame_len = SZ - 1 → 尾部剩 1 字节残尾
    std::string aligner(SZ - 8 - 1, 'A');
    ASSERT_TRUE(ch.write_request(aligner, MsgType::REQ_RPC_PROTO));
    ShmChannel::FrameView view;
    ASSERT_TRUE(ch.read_request_view(view));
    EXPECT_EQ(view.body_view(), aligner);
    ch.release_request_view();

    // 触发 wrap：生产者写残尾清零标记，再从头部写新帧
    ASSERT_TRUE(ch.write_request("x", MsgType::REQ_RPC_PROTO));
    ASSERT_TRUE(ch.read_request_view(view));
    EXPECT_EQ(view.body_view(), "x");
    EXPECT_EQ(view.type, MsgType::REQ_RPC_PROTO);
    ch.release_request_view();

    ch.destroy();
}

// 响应方向同样支持视图，且与请求方向互不影响
TEST_F(ShmChannelTest, ReadResponseViewIndependentOfRequest) {
    ShmChannel ch;
    ASSERT_TRUE(ch.create("/test_shm_gtest", 4096, 4096));
    ASSERT_TRUE(ch.write_request("req", MsgType::REQ_RPC_PROTO));
    ASSERT_TRUE(ch.write_response("resp", MsgType::RSP_RPC_PROTO));

    ShmChannel::FrameView req_view, resp_view;
    ASSERT_TRUE(ch.read_response_view(resp_view));
    EXPECT_EQ(resp_view.type, MsgType::RSP_RPC_PROTO);
    EXPECT_EQ(resp_view.body_view(), "resp");
    // 响应方向 pin 住不影响请求方向
    ASSERT_TRUE(ch.read_request_view(req_view));
    EXPECT_EQ(req_view.body_view(), "req");

    ch.release_response_view();
    ch.release_request_view();
    EXPECT_FALSE(ch.read_response_view(resp_view));
    EXPECT_FALSE(ch.read_request_view(req_view));
    ch.destroy();
}

// 帧头损坏时不能按 frame_len 前进：会越界读（越过 mmap 尾）或把整段 ring 当一帧
TEST_F(ShmChannelTest, ReadViewRejectsCorruptFrameLen) {
    for (uint32_t bad : {4u, 4096u}) {
        SCOPED_TRACE(bad);
        std::string name = "/test_shm_corrupt_" + std::to_string(bad);
        shm_unlink(name.c_str());

        ShmChannel ch;
        ASSERT_TRUE(ch.create(name, 64, 64));

        // 第二个映射指向同一物理页，用来伪造帧头
        int fd = shm_open(name.c_str(), O_RDWR, 0);
        ASSERT_GE(fd, 0);
        struct stat st {};
        ASSERT_EQ(fstat(fd, &st), 0);
        void *addr = mmap(nullptr, static_cast<size_t>(st.st_size),
                          PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
        ASSERT_NE(addr, MAP_FAILED);
        auto *ctrl = static_cast<lcz_rpc::ShmControl *>(addr);
        char *req_data = static_cast<char *>(addr) + lcz_rpc::SHM_CTRL_SIZE;
        memcpy(req_data, &bad, 4);
        ctrl->req_channel.write_idx.store(64, std::memory_order_release);

        ShmChannel::FrameView view;
        EXPECT_FALSE(ch.read_request_view(view));

        munmap(addr, static_cast<size_t>(st.st_size));
        close(fd);
        ch.destroy();
        shm_unlink(name.c_str());
    }
}

// 帧头被清成 0（跳过标记）：读端跳到 r + contig 会越过 write_idx，
// 生产者没有后续 commit 时必须返回 false，而不是在环上空转
TEST_F(ShmChannelTest, ZeroSkipHeaderPastWriteIdxReturnsFalse) {
    const char *name = "/test_shm_zero_skip";
    shm_unlink(name);

    ShmChannel ch;
    ASSERT_TRUE(ch.create(name, 64, 64));
    ASSERT_TRUE(ch.write_request("x", MsgType::REQ_RPC_PROTO));

    // 第二个映射指向同一物理页，把偏移 0 的帧头清成 0（模拟残留零字节）
    int fd = shm_open(name, O_RDWR, 0);
    ASSERT_GE(fd, 0);
    struct stat st {};
    ASSERT_EQ(fstat(fd, &st), 0);
    void *addr = mmap(nullptr, static_cast<size_t>(st.st_size),
                      PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    ASSERT_NE(addr, MAP_FAILED);
    char *req_data = static_cast<char *>(addr) + lcz_rpc::SHM_CTRL_SIZE;
    uint32_t zero = 0;
    memcpy(req_data, &zero, 4);

    std::string body; MsgType type;
    EXPECT_FALSE(ch.read_request(body, type));
    // 读端停在越过的位置：再次读同样立即返回，不空转
    EXPECT_FALSE(ch.read_request(body, type));

    munmap(addr, static_cast<size_t>(st.st_size));
    close(fd);
    ch.destroy();
    shm_unlink(name);
}

// 9. 预留/提交：reserve 到 commit 之间不发布，commit 校验身份与长度

// reserve → 写 body → commit → 对端读到完整帧
TEST_F(ShmChannelTest, ReserveCommitRoundtrip) {
    ShmChannel ch;
    ASSERT_TRUE(ch.create("/test_shm_rsv_basic", 256, 256));

    auto res = ch.reserve_request(16);
    ASSERT_TRUE(res.has_value());
    EXPECT_EQ(res->capacity(), 16u);
    memset(res->body().data(), 'a', res->body().size());
    ASSERT_TRUE(res->commit(16, MsgType::REQ_RPC_PROTO));

    std::string body; MsgType type;
    ASSERT_TRUE(ch.read_request(body, type));
    EXPECT_EQ(body, std::string(16, 'a'));
    ch.destroy();
}

// commit 长度超过 reserve 的容量：失败且不发布，ring 还能继续用
TEST_F(ShmChannelTest, CommitRejectsBodyLargerThanReservation) {
    ShmChannel ch;
    ASSERT_TRUE(ch.create("/test_shm_rsv_oversize_commit", 256, 256));

    auto res = ch.reserve_request(64);
    ASSERT_TRUE(res.has_value());
    EXPECT_FALSE(res->commit(65, MsgType::REQ_RPC_PROTO));

    ASSERT_TRUE(ch.write_request("ok", MsgType::REQ_RPC_PROTO));
    std::string body; MsgType type;
    ASSERT_TRUE(ch.read_request(body, type));
    EXPECT_EQ(body, "ok");
    EXPECT_FALSE(ch.read_request(body, type));
    ch.destroy();
}

// 同一 reservation commit 两次：第二次失败，只产生一帧
TEST_F(ShmChannelTest, DoubleCommitPublishesOnce) {
    ShmChannel ch;
    ASSERT_TRUE(ch.create("/test_shm_rsv_double_commit", 256, 256));

    auto res = ch.reserve_request(8);
    ASSERT_TRUE(res.has_value());
    ASSERT_TRUE(res->commit(8, MsgType::REQ_RPC_PROTO));
    EXPECT_FALSE(res->commit(8, MsgType::REQ_RPC_PROTO));

    std::string body; MsgType type;
    ASSERT_TRUE(ch.read_request(body, type));
    EXPECT_FALSE(ch.read_request(body, type));
    ch.destroy();
}

// move 之后从 moved-from 对象 commit：失败；新对象正常发布
TEST_F(ShmChannelTest, MovedFromReservationCannotCommit) {
    ShmChannel ch;
    ASSERT_TRUE(ch.create("/test_shm_rsv_move", 256, 256));

    auto src = ch.reserve_request(8);
    ASSERT_TRUE(src.has_value());
    auto dst = std::move(*src);
    EXPECT_FALSE(src->commit(8, MsgType::REQ_RPC_PROTO));

    memset(dst.body().data(), 'm', dst.body().size());
    ASSERT_TRUE(dst.commit(8, MsgType::REQ_RPC_PROTO));

    std::string body; MsgType type;
    ASSERT_TRUE(ch.read_request(body, type));
    EXPECT_EQ(body, std::string(8, 'm'));
    ch.destroy();
}

// abort / 析构未 commit：消费者看不到任何帧
TEST_F(ShmChannelTest, AbortedReservationIsNotPublished) {
    ShmChannel ch;
    ASSERT_TRUE(ch.create("/test_shm_rsv_abort", 256, 256));

    auto res = ch.reserve_request(8);
    ASSERT_TRUE(res.has_value());
    res->abort();
    EXPECT_FALSE(res->commit(8, MsgType::REQ_RPC_PROTO));

    {
        auto dangling = ch.reserve_request(8);
        ASSERT_TRUE(dangling.has_value());
        memset(dangling->body().data(), 'z', dangling->body().size());
    } // 析构不 commit

    std::string body; MsgType type;
    EXPECT_FALSE(ch.read_request(body, type));
    ASSERT_TRUE(ch.write_request("later", MsgType::REQ_RPC_PROTO));
    ASSERT_TRUE(ch.read_request(body, type));
    EXPECT_EQ(body, "later");
    ch.destroy();
}

// 另一个映射先发布：commit 发现 write_idx 已移动，失败且不破坏对方帧
TEST_F(ShmChannelTest, CommitDetectsForeignWriter) {
    ShmChannel creator, opener;
    ASSERT_TRUE(creator.create("/test_shm_rsv_foreign", 256, 256));
    ASSERT_TRUE(opener.open("/test_shm_rsv_foreign"));

    auto res = creator.reserve_request(16);
    ASSERT_TRUE(res.has_value());
    ASSERT_TRUE(opener.write_request("x", MsgType::REQ_RPC_PROTO));

    EXPECT_FALSE(res->commit(16, MsgType::REQ_RPC_PROTO));

    std::string body; MsgType type;
    ASSERT_TRUE(opener.read_request(body, type));
    EXPECT_EQ(body, "x");
    opener.destroy();
    creator.destroy();
}

// 单帧超过 ring 容量：reserve 立即失败，不进入等待
TEST_F(ShmChannelTest, ReserveRejectsOversizeCapacity) {
    ShmChannel ch;
    ASSERT_TRUE(ch.create("/test_shm_rsv_oversize_cap", 64, 64));
    EXPECT_FALSE(ch.reserve_request(57).has_value()); // 8 + 57 > 64
    ch.destroy();
}

// 环尾连续空间不够但总量够：跳过尾部，返回从头部开始的连续 span
TEST_F(ShmChannelTest, ReserveAtRingTailSkipsAndReturnsContiguousSpan) {
    ShmChannel ch;
    ASSERT_TRUE(ch.create("/test_shm_rsv_wrap", 128, 128));
    ASSERT_TRUE(ch.write_request(std::string(100, 'a'), MsgType::REQ_RPC_PROTO));

    std::string body; MsgType type;
    ASSERT_TRUE(ch.read_request(body, type));

    auto res = ch.reserve_request(32);
    ASSERT_TRUE(res.has_value());
    EXPECT_EQ(res->capacity(), 32u);
    EXPECT_EQ(res->start_index() % 128, 0u); // 整帧从头部开始
    memset(res->body().data(), 'b', res->body().size());
    ASSERT_TRUE(res->commit(32, MsgType::REQ_RPC_PROTO));

    ASSERT_TRUE(ch.read_request(body, type));
    EXPECT_EQ(body, std::string(32, 'b'));
    ch.destroy();
}

// 环满且 wait=0：立即失败，ring 内容不变
TEST_F(ShmChannelTest, ReserveFullRingWithoutWaitFails) {
    ShmChannel ch;
    ASSERT_TRUE(ch.create("/test_shm_rsv_full", 64, 64));
    ASSERT_TRUE(ch.write_request(std::string(56, 'x'), MsgType::REQ_RPC_PROTO));

    EXPECT_FALSE(ch.reserve_request(8, 0).has_value());

    std::string body; MsgType type;
    ASSERT_TRUE(ch.read_request(body, type));
    EXPECT_EQ(body, std::string(56, 'x'));
    ch.destroy();
}

// 环满但预算够：消费者腾出空间后 reserve 成功
TEST_F(ShmChannelTest, ReserveWaitsForConsumerToFreeSpace) {
    ShmChannel ch;
    ASSERT_TRUE(ch.create("/test_shm_rsv_wait", 64, 64));
    ASSERT_TRUE(ch.write_request(std::string(56, 'x'), MsgType::REQ_RPC_PROTO));

    std::atomic<bool> committed{false};
    std::thread producer([&] {
        auto res = ch.reserve_request(8, 500);
        if (!res)
            return;
        memset(res->body().data(), 'y', res->body().size());
        committed.store(res->commit(8, MsgType::REQ_RPC_PROTO));
    });

    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    std::string body; MsgType type;
    ASSERT_TRUE(ch.read_request(body, type)); // 消费第一帧，腾出空间
    producer.join();

    EXPECT_TRUE(committed.load());
    ASSERT_TRUE(ch.read_request(body, type));
    EXPECT_EQ(body, std::string(8, 'y'));
    ch.destroy();
}

// 通知职责：公开写操作发布成功后恰好通知一次，调用方不再补通知

TEST_F(ShmChannelTest, WriteRequestNotifiesExactlyOnce) {
    ShmChannel ch;
    ASSERT_TRUE(ch.create("/test_shm_notify_req_once", 4096, 4096));
    int efd = eventfd(0, EFD_NONBLOCK);
    ASSERT_GE(efd, 0);
    ch.set_req_notify_fd(efd);

    ASSERT_TRUE(ch.write_request("a", MsgType::REQ_RPC_PROTO, 0));
    uint64_t v = 0;
    ASSERT_EQ(::read(efd, &v, sizeof(v)), static_cast<ssize_t>(sizeof(v)));
    EXPECT_EQ(v, 1u);

    // 同一帧不能有第二次通知
    EXPECT_EQ(::read(efd, &v, sizeof(v)), -1);
    EXPECT_EQ(errno, EAGAIN);

    ch.destroy(); // destroy 负责关闭 channel 持有的 notify fd
    EXPECT_EQ(::fcntl(efd, F_GETFD), -1);
}

TEST_F(ShmChannelTest, WriteResponseNotifiesExactlyOnce) {
    ShmChannel ch;
    ASSERT_TRUE(ch.create("/test_shm_notify_resp_once", 4096, 4096));
    int efd = eventfd(0, EFD_NONBLOCK);
    ASSERT_GE(efd, 0);
    ch.set_resp_notify_fd(efd);

    ASSERT_TRUE(ch.write_response("b", MsgType::RSP_RPC_PROTO, 0));
    uint64_t v = 0;
    ASSERT_EQ(::read(efd, &v, sizeof(v)), static_cast<ssize_t>(sizeof(v)));
    EXPECT_EQ(v, 1u);

    EXPECT_EQ(::read(efd, &v, sizeof(v)), -1);
    EXPECT_EQ(errno, EAGAIN);

    ch.destroy();
    EXPECT_EQ(::fcntl(efd, F_GETFD), -1);
}

TEST_F(ShmChannelTest, DestroyClosesNotifyFdsAndIsIdempotent) {
    ShmChannel ch;
    ASSERT_TRUE(ch.create("/test_shm_notify_destroy", 4096, 4096));
    int req_fd = eventfd(0, EFD_NONBLOCK);
    int resp_fd = eventfd(0, EFD_NONBLOCK);
    ASSERT_GE(req_fd, 0);
    ASSERT_GE(resp_fd, 0);
    ch.set_req_notify_fd(req_fd);
    ch.set_resp_notify_fd(resp_fd);

    ch.destroy();
    EXPECT_EQ(::fcntl(req_fd, F_GETFD), -1);
    EXPECT_EQ(::fcntl(resp_fd, F_GETFD), -1);
    ch.destroy(); // 二次 destroy 不能重复 close 别的 fd 或崩溃
}

TEST_F(ShmChannelTest, NotifyFailureDoesNotRollbackPublishedFrame) {
    ShmChannel ch;
    ASSERT_TRUE(ch.create("/test_shm_notify_broken", 4096, 4096));
    int efd = eventfd(0, EFD_NONBLOCK);
    ASSERT_GE(efd, 0);
    ch.set_req_notify_fd(efd);
    close(efd); // channel 仍持有 fd 编号，write 会得到 EBADF

    ASSERT_TRUE(ch.write_request("still-published", MsgType::REQ_RPC_PROTO, 0));
    EXPECT_GE(ch.notify_errors(), 1u);
    EXPECT_TRUE(ch.notify_broken());
    EXPECT_FALSE(ch.peerAlive());

    // 帧已经发布：通知失败不回滚 write_idx
    std::string body;
    MsgType type;
    ASSERT_TRUE(ch.read_request(body, type));
    EXPECT_EQ(body, "still-published");

    ch.set_req_notify_fd(-1); // 避免 destroy 对已关闭 fd 二次 close
    ch.destroy();
}

// ShmServerProto 没有 Channel 读回调之外的兜底；通知丢失时必须靠 500ms 定时器排空
TEST_F(ShmChannelTest, ProtoServerDrainsWithoutNotify) {
    const std::string suffix = std::to_string(getpid());
    const std::string notify_path = "lcz_shm_test_proto_lost_" + suffix;
    const std::string shm_prefix = "lcz_shm_test_proto_lost_shm_" + suffix;
    unlink(notify_path.c_str());

    lcz_rpc::ShmServerProto server(notify_path, shm_prefix,
                                   1024 * 1024, 1024 * 1024, 16, 1);
    std::mutex mtx;
    std::condition_variable cv;
    bool handled = false;
    server.setMessageCallback([&](const lcz_rpc::BaseConnection::ptr &,
                                  lcz_rpc::BaseMessage::ptr &msg) {
        auto req = std::dynamic_pointer_cast<lcz_rpc::ProtoRpcRequest>(msg);
        if (req && req->method() == "ping") {
            std::lock_guard<std::mutex> lk(mtx);
            handled = true;
            cv.notify_one();
        }
    });

    std::thread server_thread([&]() { server.start(); });
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    int conn_fd = socket(AF_UNIX, SOCK_STREAM, 0);
    ASSERT_GE(conn_fd, 0);
    struct sockaddr_un addr = {};
    addr.sun_family = AF_UNIX;
    strncpy(addr.sun_path, notify_path.c_str(), sizeof(addr.sun_path) - 1);
    ASSERT_EQ(::connect(conn_fd, reinterpret_cast<struct sockaddr *>(&addr), sizeof(addr)), 0);

    int req_fd = -1, resp_fd = -1;
    std::string shm_name;
    ASSERT_TRUE(ShmChannel::handshake_client(conn_fd, req_fd, resp_fd, shm_name));
    // conn_fd 保持打开：关闭它会让 Server 立刻回收本会话（存活通道）

    ShmChannel ch;
    ASSERT_TRUE(ch.open(shm_name));
    // 不安装 notify fd：write_request 的 notify 是空操作，请求只能靠定时器发现
    ch.set_req_notify_fd(-1);
    ch.set_resp_notify_fd(-1);
    close(req_fd);
    close(resp_fd);

    auto req = lcz_rpc::MessageFactory::create<lcz_rpc::ProtoRpcRequest>();
    req->setId("proto-lost-1");
    req->setMethod("ping");
    req->setBody("x");
    ASSERT_TRUE(ch.write_request(req->serialize(), MsgType::REQ_RPC_PROTO));

    {
        std::unique_lock<std::mutex> lk(mtx);
        EXPECT_TRUE(cv.wait_until(lk, std::chrono::system_clock::now() + std::chrono::seconds(3),
                                  [&] { return handled; }));
    }

    server.stop(); // 先停 worker（stop 内 join），再销毁本端通道
    server_thread.join();
    ch.destroy();
    close(conn_fd); // 存活通道最后关闭
    unlink(notify_path.c_str());
}

// 10. FrameLease：一帧的 RAII 租约
// acquire 后 read_idx 停在帧起点；析构/release 才推进；重复 release 不重复推进

// 不显式 release，析构自动放行：下一帧可读，且生产者不被永久 pin 住
TEST_F(ShmChannelTest, FrameLeaseDestructorReleases)
{
    const std::string name = "/test_shm_lease_dtor";
    shm_unlink(name.c_str());
    ShmChannel ch;
    ASSERT_TRUE(ch.create(name, 4096, 4096));
    ASSERT_TRUE(ch.write_request("first", MsgType::REQ_RPC_PROTO));
    ASSERT_TRUE(ch.write_request("second", MsgType::REQ_RPC));

    {
        auto lease = ch.try_read_request_view();
        ASSERT_TRUE(lease);
        EXPECT_EQ(std::string(lease->body().data(), lease->body().size()), "first");
        EXPECT_EQ(lease->type(), MsgType::REQ_RPC_PROTO);
        // 作用域结束：析构必须推进 read_idx
    }

    auto lease = ch.try_read_request_view();
    ASSERT_TRUE(lease);
    EXPECT_EQ(std::string(lease->body().data(), lease->body().size()), "second");
    EXPECT_EQ(lease->type(), MsgType::REQ_RPC);
    lease->release();
    EXPECT_FALSE(ch.try_read_request_view());

    ch.destroy();
    shm_unlink(name.c_str());
}

// 重复 release 是 no-op：不能把 read_idx 推进两次而跳过下一帧
TEST_F(ShmChannelTest, FrameLeaseDoubleReleaseIsNoOp)
{
    const std::string name = "/test_shm_lease_double";
    shm_unlink(name.c_str());
    ShmChannel ch;
    ASSERT_TRUE(ch.create(name, 4096, 4096));
    ASSERT_TRUE(ch.write_request("first", MsgType::REQ_RPC_PROTO));

    auto lease = ch.try_read_request_view();
    ASSERT_TRUE(lease);
    lease->release();
    lease->release(); // 第二次必须 no-op
    EXPECT_FALSE(static_cast<bool>(*lease));

    // ring 里没有第二帧；double release 若推进了 read_idx，下一帧会被跳过
    EXPECT_FALSE(ch.try_read_request_view());
    ASSERT_TRUE(ch.write_request("second", MsgType::REQ_RPC_PROTO));
    auto next = ch.try_read_request_view();
    ASSERT_TRUE(next);
    EXPECT_EQ(std::string(next->body().data(), next->body().size()), "second");
    next->release();

    ch.destroy();
    shm_unlink(name.c_str());
}

// move 之后所有权转移：moved-from 析构不能解 pin，moved-to 负责释放
TEST_F(ShmChannelTest, FrameLeaseMoveTransfersOwnership)
{
    const std::string name = "/test_shm_lease_move";
    shm_unlink(name.c_str());
    ShmChannel ch;
    ASSERT_TRUE(ch.create(name, 256, 256));

    // 三帧各 68 字节（8B 头 + 60B body）；消费第一帧后 lease 第二帧，
    // 此时写位置在 204、读位置在 68，剩余空间 120 字节。
    const std::string filler(60, 'f');
    for (int i = 0; i < 3; ++i)
        ASSERT_TRUE(ch.write_request(filler, MsgType::REQ_RPC_PROTO));
    std::string body;
    MsgType type;
    ASSERT_TRUE(ch.read_request(body, type));

    std::optional<ShmChannel::FrameLease> original = ch.try_read_request_view();
    ASSERT_TRUE(original);

    std::optional<ShmChannel::FrameLease> leased;
    leased = std::move(original);
    original.reset(); // moved-from 析构：不得释放 lease
    ASSERT_TRUE(leased);
    EXPECT_FALSE(original);

    // 仍被 leased pin 住：130 字节的帧放不下（前向 52、回绕 68 都不够）
    EXPECT_FALSE(ch.write_request(std::string(122, 'x'), MsgType::REQ_RPC_PROTO, 0));

    leased.reset(); // 析构释放后生产者才能继续
    EXPECT_TRUE(ch.write_request(std::string(122, 'x'), MsgType::REQ_RPC_PROTO, 0));

    ch.destroy();
    shm_unlink(name.c_str());
}

// 未释放前再次 acquire：必须返回空，不能把同一帧再读一遍
TEST_F(ShmChannelTest, FrameLeaseHeldBlocksSecondAcquire)
{
    const std::string name = "/test_shm_lease_pinned";
    shm_unlink(name.c_str());
    ShmChannel ch;
    ASSERT_TRUE(ch.create(name, 4096, 4096));
    ASSERT_TRUE(ch.write_request("only", MsgType::REQ_RPC_PROTO));

    auto lease = ch.try_read_request_view();
    ASSERT_TRUE(lease);
    EXPECT_FALSE(ch.try_read_request_view());

    lease->release();
    EXPECT_FALSE(ch.try_read_request_view()); // 环里本来就只有一帧

    ch.destroy();
    shm_unlink(name.c_str());
}

// destroy() 之后 release：只清本地状态，不碰已解除映射的 ring
TEST_F(ShmChannelTest, FrameLeaseReleaseAfterDestroyDoesNotCrash)
{
    const std::string name = "/test_shm_lease_destroy";
    shm_unlink(name.c_str());
    ShmChannel ch;
    ASSERT_TRUE(ch.create(name, 4096, 4096));
    ASSERT_TRUE(ch.write_request("x", MsgType::REQ_RPC_PROTO));

    auto lease = ch.try_read_request_view();
    ASSERT_TRUE(lease);
    ch.destroy();
    lease->release();
    EXPECT_FALSE(static_cast<bool>(*lease));
    EXPECT_FALSE(ch.is_open());

    shm_unlink(name.c_str());
}

// acquire 与释放之间的异常必须由析构兜底，不能把 ring 永久 pin 住
TEST_F(ShmChannelTest, FrameLeaseReleasesOnException)
{
    const std::string name = "/test_shm_lease_exception";
    shm_unlink(name.c_str());
    ShmChannel ch;
    ASSERT_TRUE(ch.create(name, 4096, 4096));
    ASSERT_TRUE(ch.write_request("first", MsgType::REQ_RPC_PROTO));
    ASSERT_TRUE(ch.write_request("second", MsgType::REQ_RPC_PROTO));

    try
    {
        auto lease = ch.try_read_request_view();
        ASSERT_TRUE(lease);
        throw std::runtime_error("handler failed");
    }
    catch (const std::runtime_error &)
    {
    }

    auto next = ch.try_read_request_view();
    ASSERT_TRUE(next);
    EXPECT_EQ(std::string(next->body().data(), next->body().size()), "second");
    next->release();

    ch.destroy();
    shm_unlink(name.c_str());
}

// 环尾跳过之后 acquire：body 连续，跳过帧不会被当成数据
TEST_F(ShmChannelTest, FrameLeaseSkipsTailAndWraps)
{
    const std::string name = "/test_shm_lease_wrap";
    shm_unlink(name.c_str());
    ShmChannel ch;
    ASSERT_TRUE(ch.create(name, 128, 128));

    // 108 字节帧把写位置推到接近环尾，下一帧只能跳过尾部从 0 开始
    std::string big(100, 'B');
    ASSERT_TRUE(ch.write_request(big, MsgType::REQ_RPC_PROTO));
    std::string body;
    MsgType type;
    ASSERT_TRUE(ch.read_request(body, type));
    ASSERT_EQ(body, big);

    ASSERT_TRUE(ch.write_request("wrapped-after-skip", MsgType::REQ_RPC_PROTO));
    auto lease = ch.try_read_request_view();
    ASSERT_TRUE(lease);
    EXPECT_EQ(std::string(lease->body().data(), lease->body().size()), "wrapped-after-skip");
    EXPECT_EQ(lease->body().size(), std::string("wrapped-after-skip").size());
    lease->release();

    ch.destroy();
    shm_unlink(name.c_str());
}

// 11. PAD 帧（P1-4a）：零拷贝写路径用 PAD 吸收 builder 反向构建的前缀空隙

// 显式长度的 PAD 帧被读端跳过，拷贝读和视图读都不上报
TEST_F(ShmChannelTest, PadFrameIsSkipped)
{
    ShmChannel ch;
    ASSERT_TRUE(ch.create("/test_shm_pad_skip", 256, 256));
    ASSERT_TRUE(ch.write_request(std::string(16, 'p'), MsgType::MSG_PAD));
    ASSERT_TRUE(ch.write_request("real", MsgType::REQ_RPC_PROTO));

    std::string body;
    MsgType type;
    ASSERT_TRUE(ch.read_request(body, type));
    EXPECT_EQ(type, MsgType::REQ_RPC_PROTO);
    EXPECT_EQ(body, "real");
    EXPECT_FALSE(ch.read_request(body, type));

    // 视图/lease 路径同样跳过
    ASSERT_TRUE(ch.write_request(std::string(8, 'q'), MsgType::MSG_PAD));
    ASSERT_TRUE(ch.write_request("view", MsgType::REQ_RPC_FLAT));
    auto lease = ch.try_read_request_view();
    ASSERT_TRUE(lease.has_value());
    EXPECT_EQ(lease->type(), MsgType::REQ_RPC_FLAT);
    EXPECT_EQ(lease->body_view(), "view");
    lease->release();
    EXPECT_FALSE(ch.try_read_request_view().has_value());
    ch.destroy();
}

// commit_at 带 prefix：PAD 帧覆盖 [start, start+prefix)，真实帧紧贴其后
TEST_F(ShmChannelTest, CommitAtWithPrefixPublishesPadAndBody)
{
    ShmChannel ch;
    ASSERT_TRUE(ch.create("/test_shm_pad_prefix", 256, 256));

    auto res = ch.reserve_request(64);
    ASSERT_TRUE(res.has_value());
    // 模拟 builder 反向构建：payload 落在预留区中间，前面留 16B 空隙
    const size_t prefix = 16;
    const size_t body_len = 24;
    std::span<char> span = res->body();
    memset(span.data() + prefix, 'b', body_len);
    ASSERT_TRUE(res->commit_at(prefix, body_len, MsgType::REQ_RPC_FLAT));

    // 读端只看得到真实帧，PAD 在 read_frame_view 内部被跳过
    auto lease = ch.try_read_request_view();
    ASSERT_TRUE(lease.has_value());
    EXPECT_EQ(lease->type(), MsgType::REQ_RPC_FLAT);
    EXPECT_EQ(lease->body_view(), std::string(body_len, 'b'));
    lease->release();

    // 读端位置正好在真实帧之后：下一帧能正常读到
    ASSERT_TRUE(ch.write_request("next", MsgType::REQ_RPC_PROTO));
    std::string body;
    MsgType type;
    ASSERT_TRUE(ch.read_request(body, type));
    EXPECT_EQ(body, "next");
    ch.destroy();
}

// prefix 1–7 放不下 PAD 帧头：commit_at 拒绝发布，ring 状态不变
TEST_F(ShmChannelTest, CommitAtRejectsTinyPrefix)
{
    ShmChannel ch;
    ASSERT_TRUE(ch.create("/test_shm_pad_bad_prefix", 256, 256));

    for (size_t prefix : {1u, 4u, 7u})
    {
        auto res = ch.reserve_request(32);
        ASSERT_TRUE(res.has_value()) << "prefix=" << prefix;
        EXPECT_FALSE(res->commit_at(prefix, 8, MsgType::REQ_RPC_FLAT))
            << "prefix=" << prefix;
    }

    std::string body;
    MsgType type;
    EXPECT_FALSE(ch.read_request(body, type));
    ASSERT_TRUE(ch.write_request("ok", MsgType::REQ_RPC_PROTO));
    ASSERT_TRUE(ch.read_request(body, type));
    EXPECT_EQ(body, "ok");
    ch.destroy();
}

// 环尾跳过之后紧接 PAD 帧：读端先跳环尾、再跳 PAD、最后读到真实帧
TEST_F(ShmChannelTest, PadFrameAfterRingWrap)
{
    ShmChannel ch;
    ASSERT_TRUE(ch.create("/test_shm_pad_wrap", 128, 128));

    ASSERT_TRUE(ch.write_request(std::string(100, 'a'), MsgType::REQ_RPC_PROTO));
    std::string body;
    MsgType type;
    ASSERT_TRUE(ch.read_request(body, type)); // read_idx=108，尾部只剩 20B

    auto res = ch.reserve_request(32); // 40B 帧放不进尾部 → 从 0 重新预留
    ASSERT_TRUE(res.has_value());
    EXPECT_EQ(res->start_index() % 128, 0u);
    const size_t prefix = 12;
    const size_t body_len = 20;
    std::span<char> span = res->body();
    memset(span.data() + prefix, 'w', body_len);
    ASSERT_TRUE(res->commit_at(prefix, body_len, MsgType::REQ_RPC_FLAT));

    ASSERT_TRUE(ch.read_request(body, type));
    EXPECT_EQ(type, MsgType::REQ_RPC_FLAT);
    EXPECT_EQ(body, std::string(body_len, 'w'));
    ch.destroy();
}

// 默认段大小从 64MB 降到 8MB（按 64 客户端算，单方向常驻页从 4GB 降到 512MB）
TEST(ShmConfigTest, DefaultBufferIsEightMB) {
    EXPECT_EQ(lcz_rpc::SHM_DEFAULT_BUF_SIZE, 8u * 1024 * 1024);
}
