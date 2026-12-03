#pragma once

#include <memory>
#include <mutex>
#include <unordered_map>
#include <span>
#include "log_system/lcz_log.h"

#include <sys/mman.h>
#include <sys/stat.h>
#include <fcntl.h>
#include <unistd.h>
#include <sys/eventfd.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <arpa/inet.h>
#include <cerrno>
#include <cstring>
#include <atomic>
#include <cassert>
#include <new>
#include <string>
#include <string_view>
#include <memory>
#include <optional>

#include "abstract.hpp"
#include "message.hpp"
#include "publicconfig.hpp"

namespace lcz_rpc
{
    static constexpr size_t SHM_CTRL_SIZE = 4096;
    static constexpr uint32_t SHM_MAGIC = 0x4C435A53; // "LCZS"
    static constexpr uint32_t SHM_VERSION = 1;
    static constexpr int SHM_READY_TIMEOUT_MS = 3000; // Client 等待 Server 初始化的上限

    // 每客户端每方向默认容量。旧默认是 64MB+64MB，按 max_clients=64 算要占 8GB
    // 地址空间（tmpfs 页在写入后才分配，但一旦被写到就不会退还）。
    // 8MB 足够普通 JSON/日志类消息；大载荷作为零拷贝场景由构造参数显式调大。
    static constexpr size_t SHM_DEFAULT_BUF_SIZE = 8 * 1024 * 1024;

    // ring 满时的有界等待预算（背压）：请求方向让生产者阻塞到有空位或超时；
    // 响应方向保持 0，避免单个慢客户端把 worker 线程拖住。
    static constexpr int SHM_REQUEST_WAIT_MS = 100;
    static constexpr int SHM_RESPONSE_WAIT_MS = 0;

    // 性能矩阵用的传输计数器（P2）。只在 -DLCZ_SHM_PROFILE 的构建里由热路径
    // 累加，生产构建里 LCZ_SHM_PROFILE_ADD 展开成空语句：连一次原子读都不会有。
    // 多线程客户端共享同一份进程级计数器，所以用 relaxed 原子避免引入同步。
    struct ShmProfileCounters
    {
        std::atomic<uint64_t> write_copy_frames{0}; // write_request/write_response 帧数
        std::atomic<uint64_t> write_copy_bytes{0};  // 上述路径 memcpy 进 ring 的 body 字节
        std::atomic<uint64_t> read_copy_frames{0};  // read_request/read_response 帧数
        std::atomic<uint64_t> read_copy_bytes{0};   // 上述路径拷出 ring 的 body 字节
        std::atomic<uint64_t> heap_flat_frames{0};  // 堆 builder 写 Flat 帧的次数
        std::atomic<uint64_t> heap_flat_bytes{0};   // 堆 builder body 拷进 ring 的字节
        std::atomic<uint64_t> pad_frames{0};        // commit_at 写出的 PAD 帧
        std::atomic<uint64_t> pad_bytes{0};         // PAD 帧吸收的空隙字节
        std::atomic<uint64_t> tail_skips{0};        // 生产者环尾跳过次数
        std::atomic<uint64_t> fallbacks{0};         // Flat 直写未命中、改走堆 builder 的次数
        std::atomic<uint64_t> notify_errors{0};     // eventfd 通知失败次数
    };

    inline ShmProfileCounters &shm_profile()
    {
        static ShmProfileCounters counters;
        return counters;
    }

#ifdef LCZ_SHM_PROFILE
#define LCZ_SHM_PROFILE_ADD(field, n) \
    ::lcz_rpc::shm_profile().field.fetch_add((n), std::memory_order_relaxed)
#else
#define LCZ_SHM_PROFILE_ADD(field, n) ((void)0)
#endif

    struct ShmRingBuf
    {
        std::atomic<uint64_t> write_idx{0}; // 生产者独占写（谁写谁 load relaxed）
        std::atomic<uint64_t> read_idx{0};  // 消费者独占写（对端 load acquire）
        uint64_t data_size = 0;
        uint32_t _pad;
    };
    // 跨进程共享的原子量必须无锁且与地址无关：libatomic 的锁表按本进程地址记录，
    // 两个进程会各锁各的，等于没有互斥。x86_64/aarch64 的整型原子满足该条件。
    static_assert(std::atomic<uint64_t>::is_always_lock_free,
                  "SHM ring index must be always lock-free to work across processes");
    static_assert(std::atomic<uint32_t>::is_always_lock_free,
                  "SHM control fields must be always lock-free to work across processes");
    static_assert(std::atomic<bool>::is_always_lock_free,
                  "SHM ready flag must be always lock-free to work across processes");

    /* 让 ShmControl 的起始地址一定是 64 的倍数，
    让 atomic 操作不和无关数据挤在同一个 cache line 上*/
    struct alignas(64) ShmControl
    {
        // Server create() 完成后 store(true, release)，Client 忙等 load(acquire)
        std::atomic<bool> ready{false};

        // 残留段/旧格式检测：Client 在 ready 之后校验，不匹配直接拒绝。
        // creator_pid 用于 Server 在 EEXIST 时判断同名段是否还活着。
        std::atomic<uint32_t> magic{0};
        std::atomic<uint32_t> version{0};
        std::atomic<int32_t> creator_pid{0};

        ShmRingBuf req_channel;  // Client→Server
        ShmRingBuf resp_channel; // Server→Client
    };
    // 编译期断言，确保ShmControl没有奇怪的东西
    static_assert(sizeof(ShmControl) <= 4096);
    static_assert(alignof(ShmControl) == 64);
    static_assert(sizeof(ShmRingBuf) == 32);

    class ShmChannel
    {
    public:
        using ptr = std::shared_ptr<ShmChannel>;

        // 进程内并发契约（跨进程两个 ShmChannel 对象各持一份，仍是 SPSC）：
        //   写：同一方向的 write_*/reserve_* 可被多个线程并发调用，由该方向的
        //       写锁（_write_req_mtx/_write_resp_mtx）串行化；reserve 到 commit
        //       期间一直持锁。要真正并行请每线程一个 client/通道。
        //   读：每个方向只允许一个消费者线程；read_*_view 在 release 之前独占
        //       该帧，期间不得再次 acquire，release 后也不得继续使用 body。
        //   生命周期：create/open 与 destroy 不得与 send/read 并发。

        // Server 端
        bool create(const std::string &name, size_t req_buf_size, size_t resp_buf_size);
        //   shm_open(O_CREAT|O_RDWR|O_EXCL, 0600)；EEXIST 时仅回收创建者已退出的残留段
        //   → ftruncate(CTRL_SIZE + req_size + resp_size)
        //   → mmap(MAP_SHARED)
        //   → placement new ShmControl(_addr)
        //   → ctrl->ready.store(true, release)

        // Client 端
        bool open(const std::string &name, int timeout_ms = SHM_READY_TIMEOUT_MS);
        //   shm_open → fstat → mmap → 等 ready（超时返回 false）→ 校验 magic/version

        // 请求方向（Client → Server）
        // wait_ms > 0 时 ring 满会阻塞等待空位（有界背压），超时才返回 false
        // 发布成功后内部恰好 notify_req() 一次；调用方不要再手动通知
        // read_* 拷贝到 std::string；read_*_view 直接给出 ring 内的视图（见下）
        bool write_request(std::string_view body, MsgType type, int wait_ms = SHM_REQUEST_WAIT_MS);
        bool read_request(std::string &body, MsgType &type);

        // 响应方向（Server → Client）
        // 发布成功后内部恰好 notify_resp() 一次；调用方不要再手动通知
        bool write_response(std::string_view body, MsgType type, int wait_ms = SHM_RESPONSE_WAIT_MS);
        bool read_response(std::string &body, MsgType &type);

        // 零拷贝读视图（与 WriteReservation 对称）
        // body 直接指向 ring 内已提交的帧，不做拷贝；read_idx 在 release 前停在
        // 该帧起点，生产者据此认为这块内存仍被占用，不会覆盖它。
        // 契约：同一方向 read → release 必须成对；未 release 时再次 read 返回 false
        //       （推 read_idx 会放行生产者，让正在读的视图失效）。
        // 每个方向只允许一个消费者线程调用，view 不跨线程传递。
        struct FrameView
        {
            std::span<const char> body;      // 不含 8B 帧头
            MsgType type = MsgType::REQ_RPC; // 帧头带出的消息类型

            std::string_view body_view() const { return {body.data(), body.size()}; }
        };
        bool read_request_view(FrameView &view);
        bool read_response_view(FrameView &view);
        void release_request_view();
        void release_response_view();

        // 一帧的 RAII 租约：acquire 后 read_idx 停在帧起点，析构自动推进。
        // move-only；不得跨线程使用；destroy() 之后 release 只清本地状态，
        // 不会再碰已解除映射的 ring。
        class FrameLease
        {
        public:
            FrameLease(FrameLease &&other) noexcept
                : _owner(other._owner), _is_request(other._is_request),
                  _active(other._active), _view(other._view)
            {
                other._active = false;
                other._owner = nullptr;
            }

            FrameLease &operator=(FrameLease &&other) noexcept
            {
                if (this == &other)
                    return *this;
                release();
                _owner = other._owner;
                _is_request = other._is_request;
                _active = other._active;
                _view = other._view;
                other._active = false;
                other._owner = nullptr;
                return *this;
            }

            ~FrameLease() { release(); }

            // 幂等：推进 read_idx 放行生产者；moved-from/已释放时 no-op
            void release()
            {
                if (_active && _owner)
                    _owner->release_frame_lease(_is_request);
                _active = false;
                _owner = nullptr;
            }

            explicit operator bool() const { return _active; }
            std::span<const char> body() const
            {
                return _active ? _view.body : std::span<const char>{};
            }
            std::string_view body_view() const { return {body().data(), body().size()}; }
            MsgType type() const { return _view.type; }

        private:
            friend class ShmChannel;

            FrameLease(ShmChannel *owner, bool is_request, const FrameView &view)
                : _owner(owner), _is_request(is_request), _active(true), _view(view) {}

            ShmChannel *_owner = nullptr;
            bool _is_request = false;
            bool _active = false;
            FrameView _view;
        };

        // 成功时 read_idx 停在帧起点，lease 析构/release 才推进。
        // 上一帧未释放时再次 acquire 返回 nullopt，不会读到同一帧。
        std::optional<FrameLease> try_read_request_view();
        std::optional<FrameLease> try_read_response_view();

        // 每方向 ring 的容量（字节）；发送前可据此判断单帧是否必然放不下
        size_t req_capacity() const { return _ctrl ? _ctrl->req_channel.data_size : 0; }
        size_t resp_capacity() const { return _ctrl ? _ctrl->resp_channel.data_size : 0; }

        // 初始化握手（单客户端模式，保留向后兼容）
        bool setup_notify_server(const std::string &notify_path);
        bool setup_notify_client(const std::string &notify_path);

        // 初始化握手（多客户端模式）
        // Server 端：在已 accept 的 conn_fd 上交换 eventfd + 发送 SHM 名字
        static bool handshake_server(int conn_fd, int &req_fd, int &resp_fd,
                                     const std::string &shm_name);
        // Client 端：在已 connect 的 conn_fd 上交换 eventfd + 接收 SHM 名字
        static bool handshake_client(int conn_fd, int &req_fd, int &resp_fd,
                                     std::string &shm_name);

        // 会话存活通道：握手用的 AF_UNIX 连接在会话期间保持打开，Server 靠
        // 它感知 Client 退出（进程死亡/关闭 socket 时 epoll 报 EPOLLHUP）。
        // eventfd 两侧各持一份 fd，无法反映对端关闭，所以需要这条控制连接。
        // fd 由外部传入，destroy() 负责关闭；与事件通知 fd 一样移交所有权。
        void set_peer_fd(int fd) { _peer_fd = fd; }
        int peer_fd() const { return _peer_fd; }
        // 读空控制 socket：true = 对端已关闭（EOF 或错误），false = 仍存活。
        // 意外数据被丢弃并继续排空，避免水平触发下反复唤醒。
        static bool peer_socket_closed(int fd);

        int req_notify_fd() const { return _req_notify_fd; }   // Client→Server
        int resp_notify_fd() const { return _resp_notify_fd; } // Server→Client

        // 外部设置 eventfd（多客户端 handshake 由外部传入）
        void set_req_notify_fd(int fd)
        {
            _req_notify_fd = fd;
            if (fd >= 0)
                _req_notify_broken.store(false, std::memory_order_relaxed);
        }
        void set_resp_notify_fd(int fd)
        {
            _resp_notify_fd = fd;
            if (fd >= 0)
                _resp_notify_broken.store(false, std::memory_order_relaxed);
        }

        // 写完数据后通知对端。只由 write_request/write_response/commit 调用；
        // 调用方不应直接调用，避免同一帧被通知两次。
        // 返回值只表示唤醒是否送达：帧已经发布，失败不回滚 write_idx。
        bool notify_req() { return notify_fd(_req_notify_fd, "req", _req_notify_broken); }
        bool notify_resp() { return notify_fd(_resp_notify_fd, "resp", _resp_notify_broken); }

        // 通知失败计数（EAGAIN 视为已挂起唤醒，不计错误）
        uint64_t notify_errors() const
        {
            return _notify_errors.load(std::memory_order_relaxed);
        }
        // 任一方向的通知 fd 已失效（EBADF/EPIPE）：通道不能再可靠唤醒对端
        bool notify_broken() const
        {
            return _req_notify_broken.load(std::memory_order_relaxed) ||
                   _resp_notify_broken.load(std::memory_order_relaxed);
        }

        // 零拷贝写预留（FlatBuffers/Protobuf 直接写入 ring 用）
        // reserve → 写 body() → commit；未 commit 的数据对消费者完全不可见。
        // 同一方向的写入被该方向的写锁串行化，reserve 到 commit 期间持锁。
        class WriteReservation
        {
        public:
            WriteReservation(WriteReservation &&other) noexcept
                : _owner(other._owner), _ch(other._ch), _data(other._data),
                  _is_request(other._is_request), _start(other._start),
                  _publish_from(other._publish_from), _capacity(other._capacity),
                  _active(other._active), _lock(std::move(other._lock))
            {
                other._active = false;
                other._owner = nullptr;
                other._ch = nullptr;
            }

            WriteReservation &operator=(WriteReservation &&other) noexcept
            {
                if (this == &other)
                    return *this;
                abort(); // 目标上未提交的预留直接作废
                _owner = other._owner;
                _ch = other._ch;
                _data = other._data;
                _is_request = other._is_request;
                _start = other._start;
                _publish_from = other._publish_from;
                _capacity = other._capacity;
                _active = other._active;
                _lock = std::move(other._lock);
                other._active = false;
                other._owner = nullptr;
                other._ch = nullptr;
                return *this;
            }

            ~WriteReservation() { abort(); }

            // 从帧头之后开始，长度 == capacity()；commit_at 带 prefix 时不用这个指针
            std::span<char> body() const
            {
                if (!_active || !_ch)
                    return {};
                return {_data + _start % _ch->data_size + 8, _capacity};
            }
            size_t capacity() const { return _capacity; }
            // 帧头位置（环尾跳过之后），body 从 start_index + 8 开始
            uint64_t start_index() const { return _start; }

            // 成功：写帧头、release 发布 write_idx、恰好通知对端一次
            bool commit(size_t body_len, MsgType type) { return commit_at(0, body_len, type); }
            // prefix_len 为帧头前的空隙长度（PAD 帧用），只能是 0 或 >= 8
            bool commit_at(size_t prefix_len, size_t body_len, MsgType type);

            // 放弃预留：不写帧头、不推进 write_idx、不通知
            void abort()
            {
                if (_lock.owns_lock())
                    _lock.unlock();
                _active = false;
                _owner = nullptr;
                _ch = nullptr;
            }

        private:
            friend class ShmChannel;

            WriteReservation(ShmChannel *owner, ShmRingBuf *ch, char *data_base,
                             bool is_request, uint64_t start, uint64_t publish_from,
                             size_t capacity, std::unique_lock<std::mutex> lock)
                : _owner(owner), _ch(ch), _data(data_base), _is_request(is_request),
                  _start(start), _publish_from(publish_from), _capacity(capacity),
                  _active(true), _lock(std::move(lock)) {}

            ShmChannel *_owner = nullptr;
            ShmRingBuf *_ch = nullptr;
            char *_data = nullptr;
            bool _is_request = false;
            uint64_t _start = 0;        // 帧头逻辑位置
            uint64_t _publish_from = 0; // reserve 时的 write_idx（commit 时校验未被改动）
            size_t _capacity = 0;       // body 区可用字节数
            bool _active = false;
            std::unique_lock<std::mutex> _lock; // 从 reserve 到 commit/abort 持写锁
        };

        // body_capacity 超过单帧上限或 ring 容量：立即失败（重试不会变好）
        // 可从多个线程调用；同一方向的 reserve 到 commit/abort 由写锁串行化
        std::optional<WriteReservation> reserve_request(
            size_t body_capacity, int wait_ms = SHM_REQUEST_WAIT_MS);
        std::optional<WriteReservation> reserve_response(
            size_t body_capacity, int wait_ms = SHM_RESPONSE_WAIT_MS);

        // 生命周期
        ~ShmChannel();
        bool is_open() const { return _addr != nullptr; }
        // 对端（创建者）是否还活着：ready 仍置位且创建者进程存在。
        // 用于客户端后台线程发现 Server 退出/崩溃后把连接标记为断开。
        bool peerAlive() const;
        void destroy();
        // munmap → close → shm_unlink（仅 creator）

    private:
        // 内部读写，被公开方法委托
        std::optional<WriteReservation> reserve(ShmRingBuf &ch, char *data_base,
                                                std::mutex &mtx, bool is_request,
                                                size_t body_capacity, int wait_ms);
        bool read_from(ShmRingBuf &ch, char *data_base,
                       std::string &body, MsgType &type);

        // 读取一帧视图：跳过帧就地推进 read_idx，真实帧只记录 pinned_end
        bool read_frame_view(ShmRingBuf &ch, char *data_base,
                             uint64_t &pinned_end, FrameView &view);
        void release_frame_view(ShmRingBuf &ch, uint64_t &pinned_end);
        // 按方向释放 pin；destroy() 之后只清本地状态
        void release_frame_lease(bool is_request);

        // eventfd 写入。fd < 0 表示未配置通知（单元测试/单向场景），视为成功。
        // EAGAIN 说明计数器已非零，对端迟早会醒，也视为成功。
        // EBADF/EPIPE 标记该方向失效；其他错误只计数。所有失败都不回滚已发布的帧。
        bool notify_fd(int fd, const char *which, std::atomic<bool> &broken)
        {
            if (fd < 0)
                return true;
            uint64_t one = 1;
            for (;;)
            {
                ssize_t n = ::write(fd, &one, sizeof(one));
                if (n == static_cast<ssize_t>(sizeof(one)))
                    return true;
                int err = errno;
                if (n < 0 && err == EINTR)
                    continue;
                if (n < 0 && err == EAGAIN)
                    return true;
                uint64_t errors =
                    _notify_errors.fetch_add(1, std::memory_order_relaxed) + 1;
                LCZ_SHM_PROFILE_ADD(notify_errors, 1);
                if (n < 0 && (err == EBADF || err == EPIPE))
                    broken.store(true, std::memory_order_relaxed);
                if (errors == 1 || (errors & 1023) == 0)
                    LCZ_WARN("ShmChannel notify %s failed: fd=%d errno=%d (errors=%lu)",
                             which, fd, err, static_cast<unsigned long>(errors));
                return false;
            }
        }

        // 未释放读视图的帧尾（0 = 无）。只由该方向的消费者线程读写。
        uint64_t _req_pin_end = 0;
        uint64_t _resp_pin_end = 0;

        int _shm_fd = -1;            // shm_open 返回
        void *_addr = nullptr;       // mmap 返回的虚拟地址
        ShmControl *_ctrl = nullptr; // = _addr（两个指针指向同一块内存的开头）
        char *_req_data = nullptr;   // = _addr + 4096
        char *_resp_data = nullptr;  // = _addr + 4096 + req_buf_size
        size_t _total_size;
        std::string _name;
        int _req_notify_fd = -1;
        int _resp_notify_fd = -1;
        int _peer_fd = -1; // 会话存活用 AF_UNIX 连接（见 set_peer_fd）
        std::atomic<uint64_t> _notify_errors{0};
        std::atomic<bool> _req_notify_broken{false};
        std::atomic<bool> _resp_notify_broken{false};
        bool _is_creator = false;
        // 本进程内写者互斥：reserve 到 commit 持对应方向的锁，跨进程仍是 SPSC
        std::mutex _write_req_mtx;
        std::mutex _write_resp_mtx;
    };
}
