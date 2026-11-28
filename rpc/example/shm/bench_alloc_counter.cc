// bench_alloc_counter.cc — 替换 global operator new/delete，只做计数
// malloc_trim 不需要：每次测量是独立进程、计数器在测量窗口内取差。
#include "bench_alloc_counter.h"
#include <cstdlib>
#include <new>

namespace lcz_bench
{
    std::atomic<uint64_t> g_alloc_count{0};
}

namespace
{
    inline void *counted_alloc(std::size_t n)
    {
        lcz_bench::g_alloc_count.fetch_add(1, std::memory_order_relaxed);
        void *p = std::malloc(n ? n : 1);
        if (!p)
            throw std::bad_alloc{};
        return p;
    }

    inline void *counted_alloc_nothrow(std::size_t n) noexcept
    {
        lcz_bench::g_alloc_count.fetch_add(1, std::memory_order_relaxed);
        return std::malloc(n ? n : 1);
    }

    inline void *counted_alloc_aligned(std::size_t n, std::size_t align)
    {
        lcz_bench::g_alloc_count.fetch_add(1, std::memory_order_relaxed);
        // aligned_alloc 要求 size 是 alignment 的倍数
        std::size_t sz = (n + align - 1) & ~(align - 1);
        void *p = std::aligned_alloc(align, sz ? sz : align);
        if (!p)
            throw std::bad_alloc{};
        return p;
    }
}

void *operator new(std::size_t n) { return counted_alloc(n); }
void *operator new[](std::size_t n) { return counted_alloc(n); }
void *operator new(std::size_t n, const std::nothrow_t &) noexcept { return counted_alloc_nothrow(n); }
void *operator new[](std::size_t n, const std::nothrow_t &) noexcept { return counted_alloc_nothrow(n); }
void *operator new(std::size_t n, std::align_val_t al)
{
    return counted_alloc_aligned(n, static_cast<std::size_t>(al));
}
void *operator new[](std::size_t n, std::align_val_t al)
{
    return counted_alloc_aligned(n, static_cast<std::size_t>(al));
}

void operator delete(void *p) noexcept { std::free(p); }
void operator delete[](void *p) noexcept { std::free(p); }
void operator delete(void *p, std::size_t) noexcept { std::free(p); }
void operator delete[](void *p, std::size_t) noexcept { std::free(p); }
void operator delete(void *p, const std::nothrow_t &) noexcept { std::free(p); }
void operator delete[](void *p, const std::nothrow_t &) noexcept { std::free(p); }
void operator delete(void *p, std::align_val_t) noexcept { std::free(p); }
void operator delete[](void *p, std::align_val_t) noexcept { std::free(p); }
void operator delete(void *p, std::size_t, std::align_val_t) noexcept { std::free(p); }
void operator delete[](void *p, std::size_t, std::align_val_t) noexcept { std::free(p); }
