#pragma once
// bench_alloc_counter.h — 性能矩阵用的进程级堆分配计数
// 只链接进 benchmark 客户端（替换 global operator new/delete），
// 通过前后快照差算出"每请求堆分配次数"。
#include <atomic>
#include <cstdint>

namespace lcz_bench
{
    extern std::atomic<uint64_t> g_alloc_count;

    inline uint64_t alloc_count()
    {
        return g_alloc_count.load(std::memory_order_relaxed);
    }
}
