// shm_zc_adaptor 单元测试：RingBufAllocator 顺序分配/越界抛异常、预留区直接构建
// 越界 + FlatBuffers 上界 + ShmZcReader 零拷贝映射/strval
#include <gtest/gtest.h>
#include <cstdint>
#include <span>
#include <string>
#include <vector>
#include <sys/mman.h>
#include "src/general/shm_channel.hpp"
#include "src/general/shm_zc_adaptor.hpp"
#include "rpc_message_generated.h"
#include "flatbuffers/flatbuffers.h"

using lcz_rpc::RingBufAllocator;
using lcz_rpc::ShmZcReader;

// 顺序分配：指针连续推进，used() 累计
TEST(RingBufAllocatorTest, SequentialAllocAdvancesOffset)
{
    char buf[64];
    RingBufAllocator alloc(std::span<char>(buf, sizeof(buf)));

    uint8_t *a = alloc.allocate(4);
    uint8_t *b = alloc.allocate(8);
    ASSERT_NE(a, nullptr);
    ASSERT_NE(b, nullptr);
    EXPECT_EQ(a, reinterpret_cast<uint8_t *>(buf));
    EXPECT_EQ(b, a + 4);
    EXPECT_EQ(alloc.used(), 12u);
}

// 超出容量 → 抛 std::bad_alloc（不能返回 nullptr：FlatBuffers 会继续写），
// 且 used() 不推进
TEST(RingBufAllocatorTest, OomThrowsBadAlloc)
{
    char buf[8];
    RingBufAllocator alloc(std::span<char>(buf, sizeof(buf)));
    ASSERT_NE(alloc.allocate(8), nullptr);
    EXPECT_EQ(alloc.used(), 8u);
    EXPECT_THROW(alloc.allocate(1), std::bad_alloc); // 越界
    EXPECT_EQ(alloc.used(), 8u);                     // 不推进
}

// builder 直接写预留区越界：抛 bad_alloc 而不是写空指针；abort 后 ring 可继续用
TEST(FlatDirectWriteTest, OverflowThrowsAndReservationAborts)
{
    const std::string name = "/test_shm_zc_alloc_overflow";
    shm_unlink(name.c_str());
    lcz_rpc::ShmChannel ch;
    ASSERT_TRUE(ch.create(name, 512, 512));

    auto res = ch.reserve_request(64);
    ASSERT_TRUE(res.has_value());
    {
        std::span<char> arena = lcz_rpc::flat_arena(res->body());
        ASSERT_FALSE(arena.empty());
        RingBufAllocator alloc(arena);
        // 整个 arena 一次性分给 builder；200B 字符串必然触发第二次分配 → 抛异常
        flatbuffers::FlatBufferBuilder b(arena.size(), &alloc, false, 8);
        EXPECT_THROW(b.CreateString(std::string(200, 'x')), std::bad_alloc);
    }
    res->abort();

    // 没有半帧发布：ring 仍为空，后续写入/读取正常
    std::string body;
    lcz_rpc::MsgType type;
    EXPECT_FALSE(ch.read_request(body, type));
    ASSERT_TRUE(ch.write_request("ok", lcz_rpc::MsgType::REQ_RPC_PROTO));
    ASSERT_TRUE(ch.read_request(body, type));
    EXPECT_EQ(body, "ok");

    ch.destroy();
    shm_unlink(name.c_str());
}

// deallocate 是 no-op（ring buffer 由 commit 提交），不影响 used
TEST(RingBufAllocatorTest, DeallocateIsNoop)
{
    char buf[16];
    RingBufAllocator alloc(std::span<char>(buf, sizeof(buf)));
    uint8_t *p = alloc.allocate(4);
    alloc.deallocate(p, 4);
    EXPECT_EQ(alloc.used(), 4u);
}

// ---- FlatBuffers 上界：bound 必须覆盖 builder 实际字节数（含对齐填充） ----
namespace
{
    const size_t kBoundLens[] = {0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 15, 16, 17,
                                 31, 32, 33, 63, 64, 65, 127, 255, 1000};

    size_t build_request_size(size_t id_len, size_t method_len, size_t trace_len,
                              size_t span_len, size_t params_len)
    {
        std::string id(id_len, 'i'), method(method_len, 'm');
        std::string trace(trace_len, 't'), span(span_len, 's');
        std::string params(params_len, 'p');
        flatbuffers::FlatBufferBuilder b(256);
        auto fid = b.CreateString(id);
        auto fm = b.CreateString(method);
        auto ft = b.CreateString(trace);
        auto fs = b.CreateString(span);
        auto fv = b.CreateVector(reinterpret_cast<const uint8_t *>(params.data()), params.size());
        b.Finish(lcz_rpc::fb::CreateRpcRequest(b, fid, fm, ft, fs, fv));
        return b.GetSize();
    }
}

// 同一长度组合（各字段等长）覆盖字符串/向量的对齐边界
TEST(FlatBoundTest, RequestBoundCoversActualSize)
{
    for (size_t len : kBoundLens)
    {
        size_t actual = build_request_size(len, len, len, len, len);
        EXPECT_GE(lcz_rpc::flat_request_bound(len, len, len, len, len), actual)
            << "len=" << len;
    }
}

// 各字段长度不同时，对齐填充按字段独立累加，抽查混合组合
TEST(FlatBoundTest, RequestBoundCoversMixedLengths)
{
    const size_t combos[][5] = {
        {0, 1, 2, 3, 4},
        {1, 0, 3, 2, 0},
        {3, 7, 1, 0, 5},
        {1000, 0, 0, 0, 7},
        {0, 1000, 0, 0, 0},
        {7, 5, 3, 1, 1000},
        {65, 64, 63, 17, 9},
    };
    for (const auto &c : combos)
    {
        size_t actual = build_request_size(c[0], c[1], c[2], c[3], c[4]);
        EXPECT_GE(lcz_rpc::flat_request_bound(c[0], c[1], c[2], c[3], c[4]), actual)
            << "id=" << c[0] << " method=" << c[1] << " trace=" << c[2]
            << " span=" << c[3] << " params=" << c[4];
    }
}

// 响应侧：id 字符串 + result 向量
TEST(FlatBoundTest, ResponseBoundCoversActualSize)
{
    for (size_t id_len : kBoundLens)
    {
        for (size_t res_len : kBoundLens)
        {
            std::string id(id_len, 'i');
            std::string result(res_len, 'r');
            flatbuffers::FlatBufferBuilder b(256);
            auto fid = b.CreateString(id);
            auto rv = b.CreateVector(reinterpret_cast<const uint8_t *>(result.data()), result.size());
            b.Finish(lcz_rpc::fb::CreateRpcResponse(b, fid, 0, rv));
            EXPECT_GE(lcz_rpc::flat_response_bound(id_len, res_len), b.GetSize())
                << "id=" << id_len << " result=" << res_len;
        }
    }
}

// flat_arena：起始 8 对齐、长度按 8 取整、不越过预留区
TEST(FlatArenaTest, AlignsStartAndFits)
{
    alignas(8) char storage[64];
    for (size_t off = 0; off < 8; ++off)
    {
        std::span<char> body(storage + off, 64 - off);
        std::span<char> arena = lcz_rpc::flat_arena(body);
        ASSERT_FALSE(arena.empty()) << "off=" << off;
        EXPECT_EQ(reinterpret_cast<uintptr_t>(arena.data()) % 8, 0u) << "off=" << off;
        EXPECT_EQ(arena.size() % 8, 0u) << "off=" << off;
        EXPECT_GE(arena.data(), body.data());
        EXPECT_LE(arena.data() + arena.size(), body.data() + body.size());
    }
    // 不足 8 字节 → 空 span
    char tiny[4] = {};
    EXPECT_TRUE(lcz_rpc::flat_arena(std::span<char>(tiny, sizeof(tiny))).empty());
}

// 空数据 → as<T> 返回 nullptr
TEST(ShmZcReaderTest, EmptyDataAsNull)
{
    ShmZcReader reader(std::span<const char>{});
    EXPECT_EQ(reader.as<lcz_rpc::fb::RpcRequest>(), nullptr);
}

// 合法 FlatBuffer → 零拷贝映射，字段可读
TEST(ShmZcReaderTest, ValidDataMaps)
{
    flatbuffers::FlatBufferBuilder fbb;
    auto root = lcz_rpc::fb::CreateRpcRequestDirect(fbb, "req-1", "add", "trace-1", "span-1", nullptr);
    fbb.Finish(root);

    ShmZcReader reader(std::span<const char>(
        reinterpret_cast<const char *>(fbb.GetBufferPointer()), fbb.GetSize()));
    const auto *req = reader.as<lcz_rpc::fb::RpcRequest>();
    ASSERT_NE(req, nullptr);
    EXPECT_EQ(std::string(req->id()->str()), "req-1");
    EXPECT_EQ(std::string(req->method()->str()), "add");
    EXPECT_EQ(std::string(req->trace_id()->str()), "trace-1");
    EXPECT_EQ(std::string(req->span_id()->str()), "span-1");
}

// data()/size() 透传原始字节区间
TEST(ShmZcReaderTest, DataAndSizeAccessors)
{
    const char buf[] = "abc";
    ShmZcReader reader(std::span<const char>(buf, 3));
    EXPECT_EQ(reader.size(), 3u);
    EXPECT_EQ(static_cast<const void *>(reader.data()), static_cast<const void *>(buf));
}

// strval：null → 空串；合法 String → 内容
TEST(ShmZcReaderTest, Strval)
{
    EXPECT_EQ(ShmZcReader::strval(nullptr), "");

    flatbuffers::FlatBufferBuilder fbb;
    fbb.Finish(fbb.CreateString("hello"));
    const auto *s = flatbuffers::GetRoot<flatbuffers::String>(fbb.GetBufferPointer());
    EXPECT_EQ(ShmZcReader::strval(s), "hello");
}

// 堆上构建的 FlatBuffer → string（模拟堆回退路径的 body）
static std::string heap_request_body(const char *id, const std::vector<uint8_t> &params)
{
    flatbuffers::FlatBufferBuilder fbb(256);
    auto root = lcz_rpc::fb::CreateRpcRequestDirect(fbb, id, "echo", "", "", &params);
    fbb.Finish(root);
    return std::string(reinterpret_cast<const char *>(fbb.GetBufferPointer()), fbb.GetSize());
}

// 前一个帧长度不是 4 的倍数时 body 会错位；flat_write_body 必须用 PAD 帧
// 把 Flat body 顶回 flat_body_align，读端才能安全映射
TEST(FlatWriteBodyTest, AlignsBodyAfterOddLengthFrame)
{
    const std::string name = "/test_shm_zc_align";
    shm_unlink(name.c_str());
    lcz_rpc::ShmChannel ch;
    ASSERT_TRUE(ch.create(name, 4096, 4096));

    // "abc" → frame_len 11：write_idx = 11，紧跟的帧 body 落在偏移 19
    ASSERT_TRUE(ch.write_request("abc", lcz_rpc::MsgType::REQ_RPC_PROTO));
    std::string seen;
    lcz_rpc::MsgType seen_type;
    ASSERT_TRUE(ch.read_request(seen, seen_type));
    EXPECT_EQ(seen, "abc");

    const std::vector<uint8_t> params = {1, 2, 3, 4, 5};
    const std::string body = heap_request_body("aligned-1", params);
    ASSERT_TRUE(lcz_rpc::flat_write_body(ch, true, body,
                                         lcz_rpc::MsgType::REQ_RPC_FLAT, 0));

    auto lease = ch.try_read_request_view();
    ASSERT_TRUE(lease.has_value());
    EXPECT_EQ(lease->type(), lcz_rpc::MsgType::REQ_RPC_FLAT);
    EXPECT_EQ(reinterpret_cast<uintptr_t>(lease->body().data()) &
                  (lcz_rpc::flat_body_align - 1), 0u);

    ShmZcReader reader(lease->body());
    const auto *req = reader.as<lcz_rpc::fb::RpcRequest>();
    ASSERT_NE(req, nullptr);
    EXPECT_EQ(ShmZcReader::strval(req->id()), "aligned-1");
    ASSERT_NE(req->params(), nullptr);
    EXPECT_EQ(std::vector<uint8_t>(req->params()->begin(), req->params()->end()), params);
    lease->release();

    ch.destroy();
    shm_unlink(name.c_str());
}

// 起点已对齐时不补 PAD：body 直接落在帧头之后
TEST(FlatWriteBodyTest, NoPaddingWhenAlreadyAligned)
{
    const std::string name = "/test_shm_zc_align0";
    shm_unlink(name.c_str());
    lcz_rpc::ShmChannel ch;
    ASSERT_TRUE(ch.create(name, 4096, 4096));

    const std::string body = heap_request_body("aligned-0", {});
    ASSERT_TRUE(lcz_rpc::flat_write_body(ch, true, body,
                                         lcz_rpc::MsgType::REQ_RPC_FLAT, 0));

    auto lease = ch.try_read_request_view();
    ASSERT_TRUE(lease.has_value());
    EXPECT_EQ(reinterpret_cast<uintptr_t>(lease->body().data()) &
                  (lcz_rpc::flat_body_align - 1), 0u);
    ShmZcReader reader(lease->body());
    const auto *req = reader.as<lcz_rpc::fb::RpcRequest>();
    ASSERT_NE(req, nullptr);
    EXPECT_EQ(ShmZcReader::strval(req->id()), "aligned-0");
    lease->release();

    ch.destroy();
    shm_unlink(name.c_str());
}

// 未对齐的 Flat body 按坏帧拒绝（写端保证 flat_body_align，这里绕过
// flat_write_body 直接写，模拟旧写端/损坏帧）
TEST(ShmZcReaderTest, MisalignedDataIsRejected)
{
    const std::string name = "/test_shm_zc_misaligned";
    shm_unlink(name.c_str());
    lcz_rpc::ShmChannel ch;
    ASSERT_TRUE(ch.create(name, 4096, 4096));

    ASSERT_TRUE(ch.write_request("abc", lcz_rpc::MsgType::REQ_RPC_PROTO));
    std::string seen;
    lcz_rpc::MsgType seen_type;
    ASSERT_TRUE(ch.read_request(seen, seen_type));

    const std::string body = heap_request_body("misaligned", {});
    ASSERT_TRUE(ch.write_request(body, lcz_rpc::MsgType::REQ_RPC_FLAT, 0));

    auto lease = ch.try_read_request_view();
    ASSERT_TRUE(lease.has_value());
    // 前提：这一帧的 body 确实错位（write_idx 11 + 帧头 8 = 偏移 19）
    ASSERT_NE(reinterpret_cast<uintptr_t>(lease->body().data()) &
                  (lcz_rpc::flat_body_align - 1), 0u);

    ShmZcReader reader(lease->body());
    EXPECT_EQ(reader.as<lcz_rpc::fb::RpcRequest>(), nullptr);
    lease->release();

    ch.destroy();
    shm_unlink(name.c_str());
}
