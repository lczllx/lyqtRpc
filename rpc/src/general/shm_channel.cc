#include "./shm_channel.hpp"
#include <signal.h>
#include <chrono>
#include <thread>

namespace lcz_rpc
{
    namespace
    {
        // 同名段是否为已退出进程的残留：只有能证明创建者已死才清理。
        // 存活创建者（包括初始化中途）一律不动，避免两个 Server 互相踩。
        bool reclaim_stale_segment(const std::string &name)
        {
            int fd = shm_open(name.c_str(), O_RDWR, 0);
            if (fd < 0)
                return false;

            struct stat st;
            if (fstat(fd, &st) < 0 || static_cast<size_t>(st.st_size) < SHM_CTRL_SIZE)
            {
                // 创建者可能刚 shm_open、还没 ftruncate，无法判断，不动
                close(fd);
                return false;
            }

            void *addr = mmap(nullptr, SHM_CTRL_SIZE, PROT_READ, MAP_SHARED, fd, 0);
            if (addr == MAP_FAILED)
            {
                close(fd);
                return false;
            }

            auto *ctrl = static_cast<ShmControl *>(addr);
            bool ready = ctrl->ready.load(std::memory_order_acquire);
            uint32_t magic = ctrl->magic.load(std::memory_order_relaxed);
            uint32_t version = ctrl->version.load(std::memory_order_relaxed);
            int32_t pid = ctrl->creator_pid.load(std::memory_order_relaxed);

            bool stale = false;
            if (pid > 0)
            {
                // ESRCH ⇒ 创建者已退出；0/EPERM ⇒ 仍存活
                if (kill(static_cast<pid_t>(pid), 0) != 0 && errno == ESRCH)
                    stale = true;
            }
            else if (ready && (magic != SHM_MAGIC || version != SHM_VERSION))
            {
                // 旧格式段没有 pid：仅在已就绪（不与初始化写竞争）且布局不兼容时回收
                stale = true;
            }

            munmap(addr, SHM_CTRL_SIZE);
            close(fd);
            if (!stale)
                return false;
            return shm_unlink(name.c_str()) == 0;
        }
    }

    // Server 端
    bool ShmChannel::create(const std::string &name, size_t req_buf_size, size_t resp_buf_size)
    {
        LCZ_DEBUG("ShmChannel::create name=%s req_size=%zu resp_size=%zu",
                  name.c_str(), req_buf_size, resp_buf_size);

        // 1. shm_open：在 /dev/shm/ 下创建共享内存对象（tmpfs，纯内存不落盘）
        //    O_CREAT | O_EXCL：新建，已存在则失败，防止两个 Server 进程冲突
        int fd = shm_open(
            name.c_str(),
            O_CREAT | O_RDWR | O_EXCL,
            S_IRUSR | S_IWUSR // 仅 owner 读写
        );
        if (fd < 0 && errno == EEXIST)
        {
            // 只有创建者已退出的残留段才回收；存活 Server 的段保持 O_EXCL 保护
            if (reclaim_stale_segment(name))
            {
                LCZ_WARN("reclaimed stale shm %s, retrying create", name.c_str());
                fd = shm_open(
                    name.c_str(),
                    O_CREAT | O_RDWR | O_EXCL,
                    S_IRUSR | S_IWUSR
                );
            }
            else
            {
                LCZ_ERROR("shm %s already exists with a live creator", name.c_str());
            }
        }
        if (fd < 0)
        {
            LCZ_ERROR("shm_open %s failed, errno=%d", name.c_str(), errno);
            return false;
        }
        LCZ_DEBUG("shm_open %s success fd=%d", name.c_str(), fd);

        // 2. ftruncate：设置大小。必须先调，否则 mmap 区域访问越界 → SIGBUS
        //    布局：控制区(4KB) + 请求数据区 + 响应数据区
        _total_size = SHM_CTRL_SIZE + req_buf_size + resp_buf_size;
        LCZ_DEBUG("ftruncate %s total_size=%zu (ctrl=%zu + req=%zu + resp=%zu)",
                  name.c_str(), _total_size, SHM_CTRL_SIZE, req_buf_size, resp_buf_size);
        int ret = ftruncate(fd, _total_size);
        if (ret < 0)
        {
            LCZ_ERROR("ftruncate %s failed, errno=%d", name.c_str(), errno);
            close(fd);
            shm_unlink(name.c_str());
            return false;
        }
        LCZ_DEBUG("ftruncate %s success", name.c_str());

        // 3. mmap：把内核分配的物理内存映射到当前进程虚拟地址空间
        //    MAP_SHARED：Server 写入对 Client 立即可见（映射同一物理页）
        _addr = mmap(nullptr, _total_size, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
        if (_addr == MAP_FAILED)
        {
            LCZ_ERROR("mmap %s failed, errno=%d", name.c_str(), errno);
            close(fd);
            shm_unlink(name.c_str());
            return false;
        }
        LCZ_DEBUG("mmap %s success addr=%p", name.c_str(), _addr);

        // 4. placement new：在 mmap 原始内存上构造 ShmControl
        //    std::atomic 有内部状态，不能 memcpy，必须原地构造
        _ctrl = new (_addr) ShmControl();
        // 先写 pid，再写格式字段：EEXIST 的竞争者看到 pid 就不会误判为可回收
        _ctrl->creator_pid.store(static_cast<int32_t>(getpid()), std::memory_order_relaxed);
        _ctrl->magic.store(SHM_MAGIC, std::memory_order_relaxed);
        _ctrl->version.store(SHM_VERSION, std::memory_order_relaxed);
        _ctrl->req_channel.data_size = req_buf_size;
        _ctrl->resp_channel.data_size = resp_buf_size;
        LCZ_DEBUG("placement new ShmControl at addr=%p, req_data_size=%zu resp_data_size=%zu",
                  static_cast<void*>(_ctrl), req_buf_size, resp_buf_size);

        // 5. 计算两个数据区的起始指针
        _req_data = (char *)_addr + SHM_CTRL_SIZE; // 控制区后面
        _resp_data = _req_data + req_buf_size;     // 请求区后面
        LCZ_DEBUG("data pointers: req=%p resp=%p",
                  static_cast<void*>(_req_data), static_cast<void*>(_resp_data));

        _shm_fd = fd;
        _is_creator = true;
        _name = name;

        // 6. 宣布就绪。release 保证以上所有初始化在 store 之前对 Client 可见
        _ctrl->ready.store(true, std::memory_order_release);
        LCZ_DEBUG("ShmChannel::create %s done, ready=true (release)", name.c_str());
        return true;
    }

    // Client 端
    bool ShmChannel::open(const std::string &name, int timeout_ms)
    {
        LCZ_DEBUG("ShmChannel::open name=%s", name.c_str());

        if (_addr)
        {
            LCZ_ERROR("shm_open %s failed, already open", name.c_str());
            return false;
        }
        // 1. shm_open：打开已有共享内存，只读，不加 O_CREAT | O_EXCL
        int fd = shm_open(name.c_str(), O_RDWR, 0);
        if (fd < 0)
        {
            LCZ_ERROR("shm_open %s failed, errno=%d (Server 是否已启动?)",
                      name.c_str(), errno);
            return false;
        }
        LCZ_DEBUG("shm_open %s success fd=%d", name.c_str(), fd);

        // 2. fstat：拿 Server 用 ftruncate 设置的总大小
        struct stat st;
        if (fstat(fd, &st) < 0)
        {
            LCZ_ERROR("fstat %s failed, errno=%d", name.c_str(), errno);
            close(fd);
            return false;
        }
        _total_size = static_cast<size_t>(st.st_size);
        LCZ_DEBUG("fstat %s total_size=%zu", name.c_str(), _total_size);

        // 3. mmap：映射到本进程虚拟地址空间。MAP_SHARED → 和 Server 同一物理内存
        _addr = mmap(nullptr, _total_size, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
        if (_addr == MAP_FAILED)
        {
            LCZ_ERROR("mmap %s failed, errno=%d", name.c_str(), errno);
            close(fd);
            return false;
        }
        LCZ_DEBUG("mmap %s success addr=%p", name.c_str(), _addr);

        // 4. 取控制区指针 — Server 已用 placement new 原地构造好，直接转
        _ctrl = static_cast<ShmControl *>(_addr);

        // 5. 自旋等 Server 就绪。acquire 保证看到 data_size 等初始化值。
        //    创建者中途死亡时 ready 永远不会置位，必须有上限，否则调用线程永久挂死。
        LCZ_DEBUG("waiting for server ready (spin acquire, timeout=%dms)...", timeout_ms);
        const auto deadline = std::chrono::steady_clock::now() +
                              std::chrono::milliseconds(timeout_ms);
        while (!_ctrl->ready.load(std::memory_order_acquire))
        {
            if (std::chrono::steady_clock::now() >= deadline)
            {
                int32_t pid = _ctrl->creator_pid.load(std::memory_order_relaxed);
                LCZ_ERROR("shm %s not ready after %dms (creator_pid=%d), stale segment? try: rm /dev/shm/%s",
                          name.c_str(), timeout_ms, pid, name.c_str());
                munmap(_addr, _total_size);
                _addr = nullptr;
                _ctrl = nullptr;
                close(fd);
                return false;
            }
            __asm__("pause");
        }
        LCZ_DEBUG("server ready detected");

        // 6. 校验魔数/版本：残留段或旧格式段按错误布局解析会读坏内存，直接拒绝
        uint32_t magic = _ctrl->magic.load(std::memory_order_relaxed);
        uint32_t version = _ctrl->version.load(std::memory_order_relaxed);
        if (magic != SHM_MAGIC || version != SHM_VERSION)
        {
            LCZ_ERROR("shm %s incompatible: magic=0x%x version=%u (expect 0x%x/%u), stale segment? try: rm /dev/shm/%s",
                      name.c_str(), magic, version,
                      SHM_MAGIC, SHM_VERSION, name.c_str());
            munmap(_addr, _total_size);
            _addr = nullptr;
            _ctrl = nullptr;
            close(fd);
            return false;
        }

        // 7. 从控制区读 data_size，计算两个数据区的起始指针
        size_t req_size = _ctrl->req_channel.data_size;
        size_t resp_size = _ctrl->resp_channel.data_size;
        _req_data = static_cast<char *>(_addr) + SHM_CTRL_SIZE;
        _resp_data = _req_data + req_size;
        LCZ_DEBUG("data pointers: req=%p req_size=%zu resp=%p resp_size=%zu",
                  static_cast<void*>(_req_data), req_size,
                  static_cast<void*>(_resp_data), resp_size);

        _shm_fd = fd;
        _name = name;
        LCZ_DEBUG("ShmChannel::open %s done fd=%d", name.c_str(), fd);
        return true;
    }

    // 内部：在指定通道预留一帧的位置（持写锁，commit 之前不发布）
    // ch        — req_channel 或 resp_channel
    // data_base — 该通道数据区的起始地址
    // body_capacity — 调用方要写的 body 字节数
    // wait_ms   — ring 满时的有界等待预算（背压）；0 表示立即失败
    std::optional<ShmChannel::WriteReservation>
    ShmChannel::reserve(ShmRingBuf &ch, char *data_base, std::mutex &mtx,
                        bool is_request, size_t body_capacity, int wait_ms)
    {
        // 帧格式：| 4B frame_len | 4B msg_type | body |
        // frame_len = 8 + body_len，不含自身 4B
        if (body_capacity > UINT32_MAX - 8)
        {
            LCZ_ERROR("reserve: body too large (%zu bytes)", body_capacity);
            return std::nullopt;
        }
        uint32_t body_len = static_cast<uint32_t>(body_capacity);
        uint32_t frame_len = 8 + body_len;
        uint64_t ds = ch.data_size; // ring buffer 数据区总大小

        // 单帧永远装不下：立即失败。等满预算再失败只会把配置错误伪装成超时。
        if (ds < frame_len)
        {
            LCZ_ERROR("reserve: frame_len=%u exceeds ring capacity=%lu", frame_len, ds);
            return std::nullopt;
        }

        LCZ_DEBUG("reserve: frame_len=%u body_len=%u wait_ms=%d data_size=%lu",
                  frame_len, body_len, wait_ms, ds);

        std::unique_lock<std::mutex> lock(mtx);
        const auto deadline = std::chrono::steady_clock::now() +
                              std::chrono::milliseconds(wait_ms > 0 ? wait_ms : 0);
        int spins = 0;

        for (;;)
        {
            // 1. 读生产者位置（持锁时只有本对象在写，relaxed 够用）
            uint64_t w = ch.write_idx.load(std::memory_order_relaxed);
            //    读消费者位置（对端写的，acquire 才能看到对方的消费进度）
            uint64_t r = ch.read_idx.load(std::memory_order_acquire);

            // 2. 检查空间：总大小 - 已用 = data_size - (w - r)
            //    uint64 回绕自动正确：如 w=5 r=UINT64_MAX-10 → 5-(-11)=16 ✓
            if (ds - (w - r) >= frame_len)
            {
                uint64_t offset = w % ds;      // 环形偏移
                uint64_t contig = ds - offset; // 从 offset 到 buffer 末尾还剩多少连续字节

                // 3. 尾部连续空间够：直接预留
                if (contig >= frame_len)
                {
                    LCZ_DEBUG("reserve: start=%lu capacity=%zu", w, body_capacity);
                    return WriteReservation(this, &ch, data_base, is_request,
                                            w, w, body_capacity, std::move(lock));
                }

                // 4. 尾部放不下整帧 → 写跳过帧，从 buffer 头重新开始
                if (ds - (w + contig - r) >= frame_len)
                {
                    LCZ_DEBUG("reserve: skip %lu bytes at offset=%lu", contig, offset);
                    if (contig >= 4)
                    {
                        // 写一个 frame_len=0 的标记，consumer 读到 0 知道这是填充
                        static const uint32_t kSkip = 0;
                        memcpy(data_base + offset, &kSkip, 4);
                    }
                    else
                    {
                        // 尾部 1-3 字节残留，手动清零。否则 Consumer 读 frame_len 时
                        // 会跨 buffer 边界读到下一帧的数据，形成垃圾值
                        static const char kZero[3] = {0, 0, 0};
                        memcpy(data_base + offset, kZero, contig);
                    }
                    LCZ_SHM_PROFILE_ADD(tail_skips, 1);
                    return WriteReservation(this, &ch, data_base, is_request,
                                            w + contig, w, body_capacity, std::move(lock));
                }
            }

            // 5. 空环但帧在 w 处放不下（只可能是尾部连续空间不足）：跳过回绕后
            //    能用的是 r 之前的空间，而 r == w 意味着消费者没有数据可读，
            //    等待永远不会结束。此时数据区没有未读帧，两个索引直接归零，
            //    从 buffer 头重新开始。帧不大于环时，归零后必然放得下。
            if (w == r)
            {
                LCZ_DEBUG("reserve: empty ring, frame does not fit at offset %lu, "
                          "reset indices", w % ds);
                ch.write_idx.store(0, std::memory_order_relaxed);
                ch.read_idx.store(0, std::memory_order_release);
                continue;
            }

            // 6. 空间不足：在预算内等待消费者腾出空间（有界背压）
            if (wait_ms <= 0)
            {
                LCZ_DEBUG("reserve failed: ring full, wait_ms=0");
                return std::nullopt;
            }
            if (std::chrono::steady_clock::now() >= deadline)
            {
                LCZ_WARN("reserve failed: ring full after %dms wait (frame_len=%u)",
                         wait_ms, frame_len);
                return std::nullopt;
            }
            // 短暂拥塞先让出 CPU；持续拥塞再睡眠，避免生产者空转烧核
            if (spins++ < 32)
                std::this_thread::yield();
            else
                std::this_thread::sleep_for(std::chrono::microseconds(200));
        }
    }

    // 内部：读取一帧视图（不拷贝，不推进 read_idx）
    bool ShmChannel::read_frame_view(ShmRingBuf &ch, char *data_base,
                                     uint64_t &pinned_end, FrameView &view)
    {
        // 上一帧还没 release：调用方违约。这里不能继续读——推 read_idx 会让
        // 生产者覆盖上一帧，view 变成悬空 span。
        if (pinned_end != 0)
        {
            LCZ_WARN("read_frame_view: previous frame not released (pinned_end=%lu)", pinned_end);
            return false;
        }

        for (;;)
        {
            // 1. 读自己位置（relaxed）+ 读生产者位置（acquire）
            uint64_t r = ch.read_idx.load(std::memory_order_relaxed);
            uint64_t w = ch.write_idx.load(std::memory_order_acquire);
            if (w == r)
                return false; // 空了，没有新数据

            uint64_t ds = ch.data_size;

            // 1b. 防御：read_idx 越过 write_idx 时不能再按帧头前进。跳过标记写在
            //     生产者当前位，读端跳到 r + contig 后会短暂领先于 write_idx，
            //     等生产者 commit 追上；但如果帧头损坏（残留零字节被当成跳过帧），
            //     write_idx 永远追不上，w != r 恒真、循环不再退出，表现为 hang。
            //     差值按 uint64 回绕计算：正常回绕时 w - r 是真实剩余量，不受影响。
            if (w - r > ds)
            {
                LCZ_DEBUG("read_frame_view: read_idx=%lu ahead of write_idx=%lu, "
                          "treat as empty", r, w);
                return false;
            }

            uint64_t offset = r % ds;      // 环形偏移
            uint64_t contig = ds - offset; // 从当前位置到 buffer 末尾的连续字节数

            // 2. 尾部不足 4 字节：生产者只写了部分跳过标记（写不下完整 4B 帧头）。
            //    不能按 4B 读 frame_len：请求方向会读进响应区，响应方向会越出 mmap。
            //    真实帧至少 8 字节且必须连续，所以 contig < 4 只可能是跳过标记的残尾。
            if (contig < 4)
            {
                LCZ_DEBUG("read_frame_view hit partial skip frame, jumping %lu bytes", contig);
                ch.read_idx.store(r + contig, std::memory_order_release);
                continue;
            }

            // 3. 读帧头 4B → frame_len；0 表示生产者写的整段跳过帧
            uint32_t frame_len;
            memcpy(&frame_len, data_base + offset, 4);
            if (frame_len == 0)
            {
                LCZ_DEBUG("read_frame_view hit skip frame at offset %lu, jumping to 0", offset);
                ch.read_idx.store(r + contig, std::memory_order_release);
                continue;
            }

            // 4. 真实帧至少 8 字节（帧头），且生产者保证帧不跨尾部（放不下会写跳过帧）。
            //    不满足说明帧头已损坏，继续按它前进会越界读或绕过整段 ring。
            if (frame_len < 8 || frame_len > contig)
            {
                LCZ_ERROR("read_frame_view: corrupt frame_len=%u at offset=%lu (contig=%lu)",
                          frame_len, offset, contig);
                return false;
            }

            // 5. 读 msg_type（4B int32 → MsgType 枚举）
            int32_t mt;
            memcpy(&mt, data_base + offset + 4, 4);
            view.type = static_cast<MsgType>(mt);

            // 5b. 填充帧：零拷贝写路径里 builder 反向构建会在真实帧头前留空隙，
            //     这段空隙被写成 frame_len=prefix_len 的 MSG_PAD 帧。跳过它继续
            //     找真实帧；frame_len 已在上一步校验过 <= contig。
            if (view.type == MsgType::MSG_PAD)
            {
                ch.read_idx.store(r + frame_len, std::memory_order_release);
                continue;
            }

            // 6. body 直接指向 ring：read_idx 不动，生产者看到未消费就不会覆盖
            view.body = std::span<const char>(data_base + offset + 8, frame_len - 8);
            pinned_end = r + frame_len;

            LCZ_DEBUG("read_frame_view done: type=%d body_len=%zu pinned_end=%lu",
                      static_cast<int>(view.type), view.body.size(), pinned_end);
            return true;
        }
    }

    void ShmChannel::release_frame_view(ShmRingBuf &ch, uint64_t &pinned_end)
    {
        if (pinned_end == 0)
            return;
        // release：保证消费者读完 body 先于生产者看到新的 read_idx
        ch.read_idx.store(pinned_end, std::memory_order_release);
        pinned_end = 0;
    }

    // 内部：从指定通道读一帧（拷贝版，保留给 JSON 路径和测试）
    bool ShmChannel::read_from(ShmRingBuf &ch, char *data_base,
                               std::string &body, MsgType &type)
    {
        // 与 read_*_view 共用同一套跳过帧/越界检查，读完立刻 release
        uint64_t &pinned_end = (&ch == &_ctrl->req_channel) ? _req_pin_end : _resp_pin_end;
        FrameView view;
        if (!read_frame_view(ch, data_base, pinned_end, view))
            return false;

        body.assign(view.body.data(), view.body.size());
        LCZ_SHM_PROFILE_ADD(read_copy_frames, 1);
        LCZ_SHM_PROFILE_ADD(read_copy_bytes, view.body.size());
        type = view.type;
        release_frame_view(ch, pinned_end);
        return true;
    }

    // 请求方向（Client → Server）
    // 委托到 reserve / commit，走 req_channel
    bool ShmChannel::write_request(std::string_view body, MsgType type, int wait_ms)
    {
        LCZ_DEBUG("write_request: body_len=%zu type=%d wait_ms=%d",
                  body.size(), static_cast<int>(type), wait_ms);
        auto res = reserve_request(body.size(), wait_ms);
        if (!res)
            return false;
        if (!body.empty())
        {
            memcpy(res->body().data(), body.data(), body.size());
            LCZ_SHM_PROFILE_ADD(write_copy_frames, 1);
            LCZ_SHM_PROFILE_ADD(write_copy_bytes, body.size());
        }
        bool ok = res->commit(body.size(), type);
        LCZ_DEBUG("write_request result=%d", ok);
        return ok;
    }
    bool ShmChannel::read_request(std::string &body, MsgType &type)
    {
        bool ok = read_from(_ctrl->req_channel, _req_data, body, type);
        if (ok)
            LCZ_DEBUG("read_request: type=%d body_len=%zu", static_cast<int>(type), body.size());
        return ok;
    }

    // 响应方向（Server → Client）
    // 委托到 reserve / commit，走 resp_channel
    bool ShmChannel::write_response(std::string_view body, MsgType type, int wait_ms)
    {
        LCZ_DEBUG("write_response: body_len=%zu type=%d wait_ms=%d",
                  body.size(), static_cast<int>(type), wait_ms);
        auto res = reserve_response(body.size(), wait_ms);
        if (!res)
            return false;
        if (!body.empty())
        {
            memcpy(res->body().data(), body.data(), body.size());
            LCZ_SHM_PROFILE_ADD(write_copy_frames, 1);
            LCZ_SHM_PROFILE_ADD(write_copy_bytes, body.size());
        }
        bool ok = res->commit(body.size(), type);
        LCZ_DEBUG("write_response result=%d", ok);
        return ok;
    }
    bool ShmChannel::read_response(std::string &body, MsgType &type)
    {
        bool ok = read_from(_ctrl->resp_channel, _resp_data, body, type);
        if (ok)
            LCZ_DEBUG("read_response: type=%d body_len=%zu", static_cast<int>(type), body.size());
        return ok;
    }

    // 零拷贝读视图
    bool ShmChannel::read_request_view(FrameView &view)
    {
        if (!_ctrl)
            return false;
        return read_frame_view(_ctrl->req_channel, _req_data, _req_pin_end, view);
    }
    bool ShmChannel::read_response_view(FrameView &view)
    {
        if (!_ctrl)
            return false;
        return read_frame_view(_ctrl->resp_channel, _resp_data, _resp_pin_end, view);
    }
    void ShmChannel::release_request_view()
    {
        release_frame_lease(true);
    }
    void ShmChannel::release_response_view()
    {
        release_frame_lease(false);
    }

    // 一帧的租约：read_frame_view 只记录 pinned_end，lease 析构/release 才推进
    std::optional<ShmChannel::FrameLease> ShmChannel::try_read_request_view()
    {
        if (!_ctrl)
            return std::nullopt;
        FrameView view;
        if (!read_frame_view(_ctrl->req_channel, _req_data, _req_pin_end, view))
            return std::nullopt;
        return FrameLease(this, true, view);
    }
    std::optional<ShmChannel::FrameLease> ShmChannel::try_read_response_view()
    {
        if (!_ctrl)
            return std::nullopt;
        FrameView view;
        if (!read_frame_view(_ctrl->resp_channel, _resp_data, _resp_pin_end, view))
            return std::nullopt;
        return FrameLease(this, false, view);
    }

    void ShmChannel::release_frame_lease(bool is_request)
    {
        if (!_ctrl)
        {
            // destroy() 已解除映射：只清本地 pin 状态
            if (is_request)
                _req_pin_end = 0;
            else
                _resp_pin_end = 0;
            return;
        }
        if (is_request)
            release_frame_view(_ctrl->req_channel, _req_pin_end);
        else
            release_frame_view(_ctrl->resp_channel, _resp_pin_end);
    }

    // 析构自动清理，防止测试或异常路径泄漏 mmap / fd
    ShmChannel::~ShmChannel()
    {
        LCZ_DEBUG("~ShmChannel name=%s is_creator=%d", _name.c_str(), _is_creator);
        destroy();
    }

    // 生命周期
    void ShmChannel::destroy()
    {
        LCZ_DEBUG("ShmChannel::destroy name=%s addr=%p shm_fd=%d is_creator=%d",
                  _name.c_str(), _addr, _shm_fd, _is_creator);

        // 0. 创建者退出前撤掉 ready，对端后台线程据此判定连接已断开
        if (_is_creator && _ctrl)
            _ctrl->ready.store(false, std::memory_order_release);

        // 1. munmap：解除虚拟地址空间映射
        if (_addr)
        {
            LCZ_DEBUG("munmap addr=%p total_size=%zu", _addr, _total_size);
            munmap(_addr, _total_size);
            _addr = nullptr;
        }
        // 2. close：关闭共享内存文件描述符
        if (_shm_fd >= 0)
        {
            LCZ_DEBUG("close shm_fd=%d", _shm_fd);
            close(_shm_fd);
            _shm_fd = -1;
        }
        // 3. shm_unlink：从 /dev/shm 删除文件（仅创建者）
        if (_is_creator && !_name.empty())
        {
            LCZ_DEBUG("shm_unlink %s", _name.c_str());
            shm_unlink(_name.c_str());
            // 名字可能被服务端下一个会话复用：清掉创建者标记，避免
            // 析构函数（~ShmChannel 会再调一次 destroy）把新会话的段 unlink 掉。
            _is_creator = false;
            _name.clear();
        }
        // 4. 关闭 eventfd：handshake/setup_notify/set_* 传入后归 ShmChannel 所有
        if (_req_notify_fd >= 0)
        {
            LCZ_DEBUG("close req_notify_fd=%d", _req_notify_fd);
            close(_req_notify_fd);
            _req_notify_fd = -1;
        }
        if (_resp_notify_fd >= 0)
        {
            LCZ_DEBUG("close resp_notify_fd=%d", _resp_notify_fd);
            close(_resp_notify_fd);
            _resp_notify_fd = -1;
        }
        // 4b. 会话存活连接（多客户端模式）：由本端关闭，Server 侧 epoll 看到
        // HUP 后回收该会话的段与全部 fd
        if (_peer_fd >= 0)
        {
            LCZ_DEBUG("close peer_fd=%d", _peer_fd);
            close(_peer_fd);
            _peer_fd = -1;
        }
        // 5. 清空指针，防止悬挂引用；未释放的读视图随映射一起失效
        _ctrl = nullptr;
        _req_data = nullptr;
        _resp_data = nullptr;
        _req_pin_end = 0;
        _resp_pin_end = 0;
        LCZ_DEBUG("ShmChannel::destroy done");
    }
    // 对端存活检查
    // 客户端用：ready 被创建者撤掉，或创建者进程已不存在（kill(pid,0)=ESRCH），
    // 都说明这条通道不会再有人处理请求。pid<=0 或 pid 是自己时无法/无需判断。
    bool ShmChannel::peerAlive() const
    {
        if (!_ctrl)
            return false;
        // 通知 fd 已失效：即使对端进程还在，也无法再唤醒它处理新帧
        if (notify_broken())
            return false;
        if (!_ctrl->ready.load(std::memory_order_acquire))
            return false;
        int32_t pid = _ctrl->creator_pid.load(std::memory_order_relaxed);
        if (pid <= 0 || pid == getpid())
            return true;
        if (::kill(static_cast<pid_t>(pid), 0) == 0)
            return true;
        return errno != ESRCH; // EPERM 等说明进程还在，只是没权限发信号
    }

    // 会话存活连接：对端进程退出/主动关闭 socket 时 recv 返回 0（有序关闭）
    // 或 ECONNRESET 等错误。eventfd 不提供这类语义——两侧 fd 指向同一内核
    // 对象，一方关闭不影响另一方。
    bool ShmChannel::peer_socket_closed(int fd)
    {
        if (fd < 0)
            return false;
        char buf[64];
        for (;;)
        {
            ssize_t n = ::recv(fd, buf, sizeof(buf), MSG_DONTWAIT);
            if (n > 0)
                continue; // 控制连接上本不应有数据；丢弃后继续排空
            if (n == 0)
                return true;
            if (errno == EINTR)
                continue;
            if (errno == EAGAIN || errno == EWOULDBLOCK)
                return false;
            return true;
        }
    }

    // SCM_RIGHTS 工具函数：跨进程传递文件描述符
    // 内核做的事：在目标进程的 fd 表中创建新条目，指向同一个 struct file
    // 所以两个进程里的 fd 编号可以不同，但它们指向同一个 eventfd 内核对象

    // 通过 Unix 域 socket 连接发送一个 fd 给对端进程。
    // 返回 false 表示发送失败（对端已关闭等），调用方必须按握手失败处理。
    static bool send_fd(int conn_fd, int fd_to_send)
    {
        LCZ_DEBUG("send_fd: conn_fd=%d fd_to_send=%d", conn_fd, fd_to_send);

        char buf[1] = {'x'};                      // 至少 1 字节数据，否则 SCM_RIGHTS 不生效
        struct iovec io = {buf, sizeof(buf)};

        struct msghdr msg = {};
        msg.msg_iov    = &io;
        msg.msg_iovlen = 1;

        // CMSG_SPACE 含对齐 padding，必须用 SPACE 不能用 CMSG_LEN
        union {
            struct cmsghdr hdr;
            char buf[CMSG_SPACE(sizeof(int))];
        } cbuf;

        msg.msg_control    = &cbuf;
        msg.msg_controllen = sizeof(cbuf);

        struct cmsghdr *cmsg  = CMSG_FIRSTHDR(&msg);
        cmsg->cmsg_level = SOL_SOCKET;
        cmsg->cmsg_type  = SCM_RIGHTS;
        cmsg->cmsg_len   = CMSG_LEN(sizeof(int));
        memcpy(CMSG_DATA(cmsg), &fd_to_send, sizeof(int));

        const ssize_t sent = sendmsg(conn_fd, &msg, MSG_NOSIGNAL);
        LCZ_DEBUG("send_fd: sendmsg returned %zd", sent);
        // 发送方可以关闭 fd——对端已在内核拿到新 fd，指向同一对象
        return sent == 1;
    }

    // 从 Unix 域 socket 连接接收对端发来的 fd。
    // 返回 -1 表示对端关闭 / 无控制消息（旧实现不检查 recvmsg 返回值与
    // CMSG_FIRSTHDR，服务端拒绝连接时会对空指针 memcpy 而崩溃）。
    static int recv_fd(int conn_fd)
    {
        LCZ_DEBUG("recv_fd: conn_fd=%d", conn_fd);

        char buf[1];
        struct iovec io = {buf, sizeof(buf)};

        struct msghdr msg = {};
        msg.msg_iov    = &io;
        msg.msg_iovlen = 1;

        union {
            struct cmsghdr hdr;
            char buf[CMSG_SPACE(sizeof(int))];
        } cbuf;

        msg.msg_control    = &cbuf;
        msg.msg_controllen = sizeof(cbuf);

        const ssize_t recvd = recvmsg(conn_fd, &msg, 0);
        LCZ_DEBUG("recv_fd: recvmsg returned %zd", recvd);
        if (recvd <= 0)
        {
            LCZ_ERROR("recv_fd: recvmsg failed/fd exchange eof, errno=%d", errno);
            return -1;
        }
        struct cmsghdr *cmsg = CMSG_FIRSTHDR(&msg);
        if (!cmsg || cmsg->cmsg_level != SOL_SOCKET || cmsg->cmsg_type != SCM_RIGHTS ||
            cmsg->cmsg_len < CMSG_LEN(sizeof(int)))
        {
            LCZ_ERROR("recv_fd: no fd in cmsg (controllen=%zu)", msg.msg_controllen);
            return -1;
        }
        int fd = -1;
        memcpy(&fd, CMSG_DATA(cmsg), sizeof(int));
        LCZ_DEBUG("recv_fd: received fd=%d", fd);
        return fd;
    }

    // Server 端：bind + listen → accept → 交换 eventfd
    // Server 创建 req_notify_fd，通过 Unix socket 发给 Client，
    // 然后从同一连接收 Client 创建的 resp_notify_fd。
    // 握手完成后 conn_fd 关闭，后续通知直接读写 eventfd。
    bool ShmChannel::setup_notify_server(const std::string &notify_path)
    {
        LCZ_DEBUG("setup_notify_server: notify_path=%s", notify_path.c_str());

        // 1. 创建 Unix 域 socket，绑定到一个文件系统路径
        int listen_fd = socket(AF_UNIX, SOCK_STREAM, 0);
        if (listen_fd < 0) {
            LCZ_ERROR("setup_notify_server: socket failed errno=%d", errno);
            return false;
        }
        LCZ_DEBUG("setup_notify_server: socket listen_fd=%d", listen_fd);

        struct sockaddr_un addr = {};
        addr.sun_family = AF_UNIX;
        strncpy(addr.sun_path, notify_path.c_str(), sizeof(addr.sun_path) - 1);
        unlink(notify_path.c_str());               // 清理上次残留的 socket 文件
        LCZ_DEBUG("setup_notify_server: unlink stale socket, binding...");
        if (bind(listen_fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
            LCZ_ERROR("setup_notify_server: bind %s failed errno=%d", notify_path.c_str(), errno);
            close(listen_fd);
            return false;
        }
        LCZ_DEBUG("setup_notify_server: bind %s success", notify_path.c_str());

        if (listen(listen_fd, 1) < 0) {
            LCZ_ERROR("setup_notify_server: listen failed errno=%d", errno);
            close(listen_fd);
            unlink(notify_path.c_str());
            return false;
        }
        LCZ_DEBUG("setup_notify_server: listening, waiting for client accept...");

        // 2. 阻塞等 Client 连上来
        int conn_fd = accept(listen_fd, nullptr, nullptr);
        if (conn_fd < 0) {
            LCZ_ERROR("setup_notify_server: accept failed errno=%d", errno);
            close(listen_fd);
            unlink(notify_path.c_str());
            return false;
        }
        LCZ_DEBUG("setup_notify_server: accept conn_fd=%d", conn_fd);

        // 3. 创建自己的 eventfd（Client 写完请求后 write 这个 fd 通知 Server）
        _req_notify_fd = eventfd(0, EFD_NONBLOCK | EFD_SEMAPHORE);
        if (_req_notify_fd < 0) {
            LCZ_ERROR("setup_notify_server: eventfd failed errno=%d", errno);
            close(conn_fd); close(listen_fd);
            return false;
        }
        LCZ_DEBUG("setup_notify_server: eventfd req_fd=%d", _req_notify_fd);

        // 4. 把 req_notify_fd 发给 Client，收 Client 的 resp_notify_fd
        LCZ_DEBUG("setup_notify_server: sending req_fd=%d to client", _req_notify_fd);
        send_fd(conn_fd, _req_notify_fd);
        _resp_notify_fd = recv_fd(conn_fd);
        LCZ_DEBUG("setup_notify_server: received resp_fd=%d from client", _resp_notify_fd);

        // 5. 握手完成，关闭 Unix socket（eventfd 已独立可用）
        close(conn_fd);
        close(listen_fd);
        LCZ_DEBUG("setup_notify_server: closing socket conn_fd=%d listen_fd=%d", conn_fd, listen_fd);

        LCZ_INFO("setup_notify_server: req_fd=%d resp_fd=%d", _req_notify_fd, _resp_notify_fd);
        return true;
    }

    // Client 端：connect → 交换 eventfd
    bool ShmChannel::setup_notify_client(const std::string &notify_path)
    {
        LCZ_DEBUG("setup_notify_client: notify_path=%s", notify_path.c_str());

        // 1. 创建 Unix 域 socket 并连接 Server
        int conn_fd = socket(AF_UNIX, SOCK_STREAM, 0);
        if (conn_fd < 0) {
            LCZ_ERROR("setup_notify_client: socket failed errno=%d", errno);
            return false;
        }
        LCZ_DEBUG("setup_notify_client: socket conn_fd=%d", conn_fd);

        struct sockaddr_un addr = {};
        addr.sun_family = AF_UNIX;
        strncpy(addr.sun_path, notify_path.c_str(), sizeof(addr.sun_path) - 1);
        LCZ_DEBUG("setup_notify_client: connecting to %s ...", notify_path.c_str());
        if (connect(conn_fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
            LCZ_ERROR("setup_notify_client: connect %s failed errno=%d (server 是否已启动?)",
                      notify_path.c_str(), errno);
            close(conn_fd);
            return false;
        }
        LCZ_DEBUG("setup_notify_client: connect success");

        // 2. 收 Server 的 req_notify_fd
        _req_notify_fd = recv_fd(conn_fd);
        LCZ_DEBUG("setup_notify_client: received req_fd=%d from server", _req_notify_fd);

        // 3. 创建自己的 eventfd（Server 写完响应后 write 这个 fd 通知 Client）
        _resp_notify_fd = eventfd(0, EFD_NONBLOCK | EFD_SEMAPHORE);
        if (_resp_notify_fd < 0) {
            LCZ_ERROR("setup_notify_client: eventfd failed errno=%d", errno);
            close(conn_fd);
            return false;
        }
        LCZ_DEBUG("setup_notify_client: eventfd resp_fd=%d", _resp_notify_fd);

        // 4. 把自己的 resp_notify_fd 发给 Server
        LCZ_DEBUG("setup_notify_client: sending resp_fd=%d to server", _resp_notify_fd);
        send_fd(conn_fd, _resp_notify_fd);

        // 5. 握手完成
        close(conn_fd);
        LCZ_DEBUG("setup_notify_client: closing socket conn_fd=%d", conn_fd);

        LCZ_INFO("setup_notify_client: req_fd=%d resp_fd=%d", _req_notify_fd, _resp_notify_fd);
        return true;
    }

    // 多客户端握手（Server 端）
    // 在已 accept 的 conn_fd 上：创建 req eventfd → 发给 client → 发 SHM 名字 → 收 resp eventfd
    // 握手完成后 conn_fd 不关闭：它作为会话存活通道交给 ShmChannel::set_peer_fd。
    bool ShmChannel::handshake_server(int conn_fd, int &req_fd, int &resp_fd,
                                      const std::string &shm_name)
    {
        LCZ_DEBUG("handshake_server: conn_fd=%d shm_name=%s", conn_fd, shm_name.c_str());

        // 1. 创建 req eventfd（Server 收请求）
        req_fd = eventfd(0, EFD_NONBLOCK | EFD_SEMAPHORE);
        if (req_fd < 0) {
            LCZ_ERROR("handshake_server: eventfd failed errno=%d", errno);
            return false;
        }

        // 2. 发 req_fd 给 client
        if (!send_fd(conn_fd, req_fd)) {
            LCZ_ERROR("handshake_server: send req_fd failed");
            close(req_fd); req_fd = -1;
            return false;
        }
        LCZ_DEBUG("handshake_server: sent req_fd=%d", req_fd);

        // 3. 发 SHM 名字（4B 长度 + 字符串）
        uint32_t name_len = static_cast<uint32_t>(shm_name.size());
        uint32_t name_len_net = htonl(name_len);
        if (::write(conn_fd, &name_len_net, 4) != 4) {
            LCZ_ERROR("handshake_server: write name_len failed");
            close(req_fd); req_fd = -1; return false;
        }
        if (::write(conn_fd, shm_name.data(), name_len) != static_cast<ssize_t>(name_len)) {
            LCZ_ERROR("handshake_server: write name failed");
            close(req_fd); req_fd = -1; return false;
        }
        LCZ_DEBUG("handshake_server: sent shm_name=%s", shm_name.c_str());

        // 4. 收 client 的 resp eventfd（client 提前退出时返回 -1）
        resp_fd = recv_fd(conn_fd);
        if (resp_fd < 0) {
            LCZ_ERROR("handshake_server: recv resp_fd failed");
            close(req_fd); req_fd = -1;
            return false;
        }
        LCZ_DEBUG("handshake_server: received resp_fd=%d", resp_fd);

        return true;
    }

    // 多客户端握手（Client 端）
    // 在已 connect 的 conn_fd 上：收 req eventfd → 收 SHM 名字 → 创建 resp eventfd → 发给 server
    // 握手完成后 conn_fd 不关闭：它作为会话存活通道交给 ShmChannel::set_peer_fd。
    bool ShmChannel::handshake_client(int conn_fd, int &req_fd, int &resp_fd,
                                      std::string &shm_name)
    {
        LCZ_DEBUG("handshake_client: conn_fd=%d", conn_fd);

        // 1. 收 server 的 req eventfd（并发会话已满时服务端会立即 close：
        //    recv_fd 必须按失败处理，不能对空 cmsg 解引用）
        req_fd = recv_fd(conn_fd);
        if (req_fd < 0) {
            LCZ_ERROR("handshake_client: recv req_fd failed (server busy/rejected?)");
            return false;
        }
        LCZ_DEBUG("handshake_client: received req_fd=%d", req_fd);

        // 2. 收 SHM 名字
        uint32_t name_len_net = 0;
        if (::read(conn_fd, &name_len_net, 4) != 4) {
            LCZ_ERROR("handshake_client: read name_len failed");
            close(req_fd); req_fd = -1;
            return false;
        }
        uint32_t name_len = ntohl(name_len_net);
        if (name_len == 0 || name_len > 1024) {
            LCZ_ERROR("handshake_client: invalid shm name length %u", name_len);
            close(req_fd); req_fd = -1;
            return false;
        }
        shm_name.resize(name_len);
        if (::read(conn_fd, &shm_name[0], name_len) != static_cast<ssize_t>(name_len)) {
            LCZ_ERROR("handshake_client: read name failed");
            close(req_fd); req_fd = -1;
            return false;
        }
        LCZ_DEBUG("handshake_client: received shm_name=%s", shm_name.c_str());

        // 3. 创建 resp eventfd（Client 收响应）
        resp_fd = eventfd(0, EFD_NONBLOCK | EFD_SEMAPHORE);
        if (resp_fd < 0) {
            LCZ_ERROR("handshake_client: eventfd failed errno=%d", errno);
            close(req_fd); req_fd = -1;
            return false;
        }

        // 4. 发 resp_fd 给 server
        if (!send_fd(conn_fd, resp_fd)) {
            LCZ_ERROR("handshake_client: send resp_fd failed");
            close(req_fd); close(resp_fd);
            req_fd = resp_fd = -1;
            return false;
        }
        LCZ_DEBUG("handshake_client: sent resp_fd=%d", resp_fd);

        return true;
    }

    // 零拷贝写入原语（FlatBuffers/Protobuf 直接写入 ring buffer）

    std::optional<ShmChannel::WriteReservation>
    ShmChannel::reserve_request(size_t body_capacity, int wait_ms)
    {
        if (!_ctrl)
            return std::nullopt;
        return reserve(_ctrl->req_channel, _req_data, _write_req_mtx, true,
                       body_capacity, wait_ms);
    }

    std::optional<ShmChannel::WriteReservation>
    ShmChannel::reserve_response(size_t body_capacity, int wait_ms)
    {
        if (!_ctrl)
            return std::nullopt;
        return reserve(_ctrl->resp_channel, _resp_data, _write_resp_mtx, false,
                       body_capacity, wait_ms);
    }

    bool ShmChannel::WriteReservation::commit_at(size_t prefix_len, size_t body_len,
                                                 MsgType type)
    {
        if (!_active || !_ch || !_owner)
            return false;
        // prefix_len 只能是 0 或 >= 8（空隙要能放下一整个 PAD 帧头）
        if (body_len > _capacity || prefix_len > _capacity ||
            (prefix_len != 0 && prefix_len < 8) ||
            body_len > _capacity - prefix_len)
        {
            LCZ_ERROR("commit_at: invalid len (prefix=%zu body=%zu capacity=%zu)",
                      prefix_len, body_len, _capacity);
            abort();
            return false;
        }
        // 持锁时应当恒真：作为防御，防止另一个映射或 double commit 已推走 write_idx
        uint64_t w = _ch->write_idx.load(std::memory_order_relaxed);
        if (w != _publish_from)
        {
            LCZ_ERROR("commit_at: write_idx moved (publish_from=%lu now=%lu)",
                      _publish_from, w);
            abort();
            return false;
        }

        // prefix 空隙写成显式长度的 PAD 帧：读端按 frame_len 跳过，不会把
        // 空隙里的残留字节当成帧头。PAD 帧必须写在真实帧头之前发布。
        if (prefix_len > 0)
        {
            uint64_t pad_offset = _start % _ch->data_size;
            uint32_t pad_len = static_cast<uint32_t>(prefix_len);
            int32_t pad_type = static_cast<int32_t>(MsgType::MSG_PAD);
            memcpy(_data + pad_offset, &pad_len, 4);
            memcpy(_data + pad_offset + 4, &pad_type, 4);
            LCZ_SHM_PROFILE_ADD(pad_frames, 1);
            LCZ_SHM_PROFILE_ADD(pad_bytes, prefix_len);
        }

        uint64_t offset = (_start + prefix_len) % _ch->data_size;
        uint32_t frame_len = static_cast<uint32_t>(8 + body_len);
        int32_t mt = static_cast<int32_t>(type);
        memcpy(_data + offset, &frame_len, 4);
        memcpy(_data + offset + 4, &mt, 4);

        // release：保证上面的帧头写完，对端 acquire 才能看到
        _ch->write_idx.store(_start + prefix_len + frame_len, std::memory_order_release);
        // 发布成功恰好通知一次；通知失败不回滚已发布的帧
        if (_is_request)
            _owner->notify_req();
        else
            _owner->notify_resp();

        _active = false;
        _owner = nullptr;
        _ch = nullptr;
        _lock.unlock();
        return true;
    }

} // namespace lcz_rpc

