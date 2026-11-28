#pragma once
// shm_zc_adaptor.hpp — SHM 零拷贝序列化适配层
// RingBufAllocator: FlatBufferBuilder 的自定义分配器，直接写入 ring buffer
// ShmZcReader:      零拷贝读取，从 body 字节流直接映射 FlatBuffers 对象
//
// 使用示例：
//   // 写端（零拷贝）：预留连续 body 区 → 直接写入 → commit 发布
//   auto res = channel.reserve_request(body_size);
//   if (!res) return false;
//   std::span<char> body = res->body();
//   res->commit(body_size, MsgType::REQ_RPC_FLAT);
//
//   // 读端（零拷贝）：
//   ShmZcReader reader(body);
//   auto* req = reader.as<lcz_rpc::fb::RpcRequest>();
//   std::string id = req->id()->str();  // 无 deserialize

#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <new>
#include <span>
#include <string>
#include <string_view>
#include <typeinfo>
#include "./publicconfig.hpp"
#include "./shm_channel.hpp"
#include "./log_system/lcz_log.h"
#include "flatbuffers/flatbuffers.h"
#include <concepts>
#include <type_traits>

namespace lcz_rpc
{

    // Ring Buffer 分配器
    // 注入 FlatBufferBuilder，使序列化输出直接写入 ring buffer 的 body 区域
    class RingBufAllocator : public flatbuffers::Allocator
    {
    public:
        RingBufAllocator(std::span<char> buf)
            : _buf(reinterpret_cast<uint8_t *>(buf.data())), _capacity(buf.size()) {}

        // 越界必须抛异常：FlatBuffers 的 vector_downward::reallocate 在分配失败后
        // 仍会用返回指针继续写，返回 nullptr 会直接写空指针（segfault / 堆破坏）。
        uint8_t *allocate(size_t size) override
        {
            if (_offset + size > _capacity)
            {
                LCZ_WARN("RingBufAllocator OOM: need=%zu offset=%zu capacity=%zu",
                         size, _offset, _capacity);
                throw std::bad_alloc{};
            }
            uint8_t *ptr = _buf + _offset;
            _offset += size;
            return ptr;
        }

        void deallocate(uint8_t * /*p*/, size_t /*size*/) override
        {
            // Ring buffer 不需要释放，写入后由 commit 提交
        }

        size_t used() const { return _offset; }

    private:
        uint8_t *_buf;
        size_t _capacity;
        size_t _offset = 0;
    };

    // FlatBuffers 需要 buffer 起点按 schema 内最大标量对齐。RpcRequest /
    // RpcResponse 的字段全是 uoffset / vtable 偏移 / 长度 / uint8 向量，最大
    // 4 字节；builder 传入的 min_align=8 只是构建提示，实测输出长度常是
    // 4 mod 8、起点因此落在 4 mod 8（仍是 4 对齐）。若 schema 以后加 64 位
    // 字段，这里和直写路径都要按 8 重新处理。
    static constexpr size_t flat_body_align = 4;

    // ---- FlatBuffers 线性 buffer 上界估算（计划 §4.5） ----
    // 只需保证 bound >= builder.GetSize()：估小了分配时抛 bad_alloc（安全回退到
    // 堆 builder），估大了只是多留一段 PAD 空间。对齐边界由单测覆盖。
    inline size_t flat_align4(size_t n) { return (n + 3) & ~size_t(3); }

    // 请求：root(4) + 单表 vtable/对象/对齐余量(64) + 4 个字符串 + params 向量。
    // 每个字符串：长度前缀 4 + 结尾 '\0' 1 + 对齐填充 + table 内 4B uoffset。
    inline size_t flat_request_bound(size_t id_len, size_t method_len,
                                     size_t trace_id_len, size_t span_id_len,
                                     size_t params_len)
    {
        auto str = [](size_t n) { return flat_align4(n + 1) + 8; };
        return 64 + str(id_len) + str(method_len) + str(trace_id_len) +
               str(span_id_len) + (flat_align4(params_len) + 8);
    }

    // 响应：root + 单表 + id 字符串 + result 向量
    inline size_t flat_response_bound(size_t id_len, size_t result_len)
    {
        auto str = [](size_t n) { return flat_align4(n + 1) + 8; };
        return 64 + str(id_len) + (flat_align4(result_len) + 8);
    }

    // 空的 std::string_view / std::span 的 data() 可能是 nullptr；FlatBuffers 内部
    // 按长度 memcpy，即使长度为 0 也不该把空指针交给它。这里统一换成合法空地址。
    inline flatbuffers::Offset<flatbuffers::String>
    flat_create_string(flatbuffers::FlatBufferBuilder &builder, std::string_view s)
    {
        return s.empty() ? builder.CreateString("") : builder.CreateString(s.data(), s.size());
    }

    inline flatbuffers::Offset<flatbuffers::Vector<uint8_t>>
    flat_create_bytes(flatbuffers::FlatBufferBuilder &builder, std::span<const uint8_t> bytes)
    {
        static const uint8_t empty = 0;
        return builder.CreateVector(bytes.empty() ? &empty : bytes.data(), bytes.size());
    }

    // 调试开关：LCZ_SHM_DISABLE_DIRECT_WRITE=1 时跳过 ring 内直接构建，强制走
    // 堆 builder 回退路径。直接写只在“上界放不下 / 构建越界”时回退，正常流量
    // 难以稳定命中；该开关让回退路径可被确定性覆盖与对比（与 LCZ_SHM_WRITE_WAIT_MS
    // 同类调试口），在 client/server 构造时读取。
    inline bool flat_direct_write_disabled()
    {
        const char *v = std::getenv("LCZ_SHM_DISABLE_DIRECT_WRITE");
        return v && *v && *v != '0';
    }

    // 在预留区里选一个 8 字节对齐的 arena 给 FlatBufferBuilder。
    // builder 反向构建、按 arena 末尾对齐计算偏移，因此 arena 起始地址必须
    // 8 对齐，否则序列化结果在 ring 里是未对齐访问。起始处让出的字节由
    // PAD 帧吸收（调用方把它计入 prefix_len）。
    // 预留区不足 8 字节时返回空 span，调用方按分配失败处理。
    inline std::span<char> flat_arena(std::span<char> body)
    {
        auto addr = reinterpret_cast<uintptr_t>(body.data());
        size_t off = (8 - (addr & 7)) & 7;
        if (body.size() <= off)
            return {};
        return {body.data() + off, (body.size() - off) & ~size_t(7)};
    }

    // 把堆上构建好的 FlatBuffers body 写进 ring，并保证 body 起点按
    // flat_body_align 对齐。ring 只按写入量推进 write_idx：前一个帧长度不是
    // 对齐倍数的帧（JSON/proto）会让下一帧 body 落在非对齐地址上，
    // FlatBuffers 读标量就变成未对齐访问。这里多预留 16 字节，按 body() 的
    // 实际地址算需要补的字节，经 commit_at 写成 PAD 帧。PAD 帧至少 8 字节
    // （要放自己的帧头），所以实际补 9–11 字节；起点已经对齐时不补。
    inline bool flat_write_body(ShmChannel &channel, bool is_request,
                                std::string_view body, MsgType type, int wait_ms)
    {
        auto res = is_request
                       ? channel.reserve_request(body.size() + 16, wait_ms)
                       : channel.reserve_response(body.size() + 16, wait_ms);
        if (!res)
            return false;

        LCZ_SHM_PROFILE_ADD(heap_flat_frames, 1);
        LCZ_SHM_PROFILE_ADD(heap_flat_bytes, body.size());
        std::span<char> dst = res->body();
        size_t mis = static_cast<size_t>(reinterpret_cast<uintptr_t>(dst.data()) &
                                         (flat_body_align - 1));
        if (mis == 0)
        {
            if (!body.empty())
                memcpy(dst.data(), body.data(), body.size());
            return res->commit(body.size(), type);
        }
        size_t prefix = (flat_body_align - mis) + 8;
        memcpy(dst.data() + prefix, body.data(), body.size());
        return res->commit_at(prefix, body.size(), type);
    }

    // 零拷贝读取辅助
    // 从 read_request_view/read_response_view 拿到的 body 构造，
    // 直接 cast 为 FlatBuffers 对象，无 deserialize 开销、也不拷贝 body
    // FlatBuffers 生成的 Table 类型。flatc 生成的表是 : private ::flatbuffers::Table
    // （刻意隐藏 Table 的公开接口），std::derived_from 要求 Derived* → Base* 可转换，
    // 私有继承下为假；std::is_base_of 只看继承关系、不看访问级别，因此用 is_base_of_v。
    template <typename T>
    concept FlatBufferTable = std::is_base_of_v<flatbuffers::Table, T>;

    class ShmZcReader
    {
    public:
        // 单一入口：std::string / std::string_view / const char 数组都能隐式转
        // std::span<const char>（span 的 contiguous-range 构造），不再需要各自的构造
        explicit ShmZcReader(std::span<const char> data)
            : _data(data.data()), _size(data.size()) {}

        // 零拷贝映射为 FlatBuffers Table —— 不拷贝、不解析
        template <FlatBufferTable T>
        const T *as() const
        {
            if (!_data || _size == 0)
                return nullptr;
            // FlatBuffers 按 schema 里最大的标量对齐读（当前 RpcRequest /
            // RpcResponse 只有 4 字节标量，见 flat_body_align）；写端保证 Flat 帧
            // body 满足该对齐（flat_arena 直写 / flat_write_body 堆写）。未对齐的
            // 帧按坏帧拒绝，避免在严格对齐平台上把未对齐访问变成 SIGBUS。
            if (reinterpret_cast<uintptr_t>(_data) & (flat_body_align - 1))
            {
                LCZ_ERROR("ShmZcReader::as<%s> misaligned body %p",
                          typeid(T).name(), static_cast<const void *>(_data));
                return nullptr;
            }
            auto *root = flatbuffers::GetRoot<T>(_data);
            flatbuffers::Verifier verifier(reinterpret_cast<const uint8_t *>(_data), _size);
            if (!root || !root->Verify(verifier))
            {
                LCZ_ERROR("ShmZcReader::as<%s> verification failed", typeid(T).name());
                return nullptr;
            }
            return root;
        }

        const char *data() const { return _data; }
        size_t size() const { return _size; }

        static std::string strval(const flatbuffers::String *s)
        {
            return s ? s->str() : std::string();
        }

        // 零拷贝视图：指向 ring 内的字节，随租约失效，不得保存
        static std::string_view strview(const flatbuffers::String *s)
        {
            return s ? std::string_view(s->c_str(), s->size()) : std::string_view();
        }

    private:
        const char *_data = nullptr;
        size_t _size = 0;
    };

} // namespace lcz_rpc
