#pragma once
// =============================================================================
// http_server.hpp — HTTP/1.1 服务器（Phase 1：HTTP 接入层）
// =============================================================================
// 底层网络：dlmuduo::TcpServer（accept / epoll / IO 线程池 / Buffer / 连接管理），
// 不手写 socket/epoll，不管理线程生命周期。和 RpcServer 用的是完全相同的 dlmuduo 基础设施。
// （原基于 muduo，已迁移到自有网络库 dlmuduo；dlmuduo 的 TcpServer 自带 base loop，
//   构造函数只接收端口号，Start() 阻塞进入主事件循环，不再需要外部传入 EventLoop。）
//
// 上层解析：手写 HTTP 请求行 + 头部 + Content-Length body 的拆解逻辑。
//
// 线程模型：
//   setThreadNum(N) 控制 dlmuduo IO 线程池大小，每个连接收到的数据由 dlmuduo 回调
//   drive，解析全程在 IO 线程栈上完成——不创建额外线程、不跨线程传递请求状态、
//   不做异步派发。响应组装使用 dlmuduo::Buffer，复用 dlmuduo 的 I/O 路径。
//
// 用法（和 RpcServer 同款接口风格）：
//   lcz_gateway::HttpServer srv(8080, 4);
//   srv.setCallback([](const HttpReq& req, HttpResp* resp) { ... });
//   srv.start();  // 阻塞，直到 srv.stop() 被（信号处理器等）跨线程调用
// =============================================================================
#include "TcpServer.hpp"
#include "Connection.hpp"
#include "Buffer.hpp"
#include "CallbackTypes.hpp"
#include <string>
#include <string_view>
#include <charconv>
#include <map>
#include <cstring>
#include <strings.h> // strcasecmp
#include <functional>
#include "LoopThread.hpp"
#include <atomic>
#include <array>
#include <mutex>

namespace lcz_gateway
{

    // HTTP 请求——只存网关用到的字段，不实现完整 RFC 7230
    struct HttpReq
    {
        std::string method; // "GET" / "POST"
        std::string path;   // "/api/echo"
        std::map<std::string, std::string> headers;
        std::string body; // 按 Content-Length 读取的请求体
    };

    // HTTP 响应——回调内 fill，由 HttpServer 组装成字节流发送
    struct HttpResp
    {
        int status = 200;
        std::string status_msg; // 空则按 status 自动填 "OK"/"Not Found"/...
        std::map<std::string, std::string> headers;
        std::string body;

        void setContentType(const std::string &t) { headers["Content-Type"] = t; }
        void setBody(const std::string &b) { body = b; }
    };

    class HttpServer
    {
    public:
        using Callback = std::function<void(const HttpReq &, HttpResp *)>;

        // port: 监听端口
        // thread_num: dlmuduo IO 线程数，默认 4，和 RpcServer 一致
        HttpServer(uint16_t port, int thread_num = 4)
            : _server(port)
        {
            if (thread_num > 0)
                _server.SetThreadCnt(thread_num);
            // 消息回调绑定到本类的 onMessage，由 dlmuduo IO 线程驱动
            // （dlmuduo 的 MessageCallBack 为 (PtrConnection, Buffer*)，无 Timestamp）
            _server.SetMessageCallBack(
                [this](const PtrConnection &conn, Buffer *buf)
                {
                    onMessage(conn, buf);
                });
        }

        void setCallback(const Callback &cb) { _cb = cb; }
        void setThreadNum(int n) { _server.SetThreadCnt(n); }
        // 仅网关的同步 RPC 路由需要隔离，普通 HTTP 回调仍直接执行。
        void setBlockingRoute(std::function<bool(const HttpReq &)> match) { _blocking = std::move(match); }
        void start()
        {
            if (_blocking) {
                for (auto &slot : _slots) {
                    slot.worker = std::make_unique<LoopThread>();
                    slot.loop = slot.worker->startLoop();
                }
            }
            _server.Start();
            {
                std::lock_guard<std::mutex> lock(_mutex);
                _stopping = true;
            }
            for (auto &slot : _slots)
                slot.worker.reset();
        }
        void stop() { _server.Stop(); }   // 线程安全，唤醒 Start() 返回

    private:
        // 只移动本次解析的视图，半包返回时原始 Buffer 保持不变。
        static bool readLine(std::string_view &input, std::string *line)
        {
            auto lf = input.find('\n');
            if (lf == input.npos) return false;
            auto value = input.substr(0, lf);
            if (value.ends_with('\r')) value.remove_suffix(1);
            line->assign(value);
            input.remove_prefix(lf + 1);
            return true;
        }

        // ---- HTTP 请求解析 ----
        // 在单个 onMessage 回调中完成"请求行→头部→body"的同步解析。
        // 粘包/半包由 dlmuduo Buffer 和返回语义处理：数据不够时直接 return，
        // dlmuduo 下次触发 onMessage 时 buf 中已追加新到达的字节，继续从上次中断处解析。
        // 单个请求最大 body 上限 10 MB，防止恶意大包撑爆内存。
        void onMessage(const PtrConnection &conn, Buffer *buf)
        {
            // 短连接只处理一个请求，等待后端期间不再派发。
            if (conn->GetContext()->has_value()) {
                buf->MoveReadoffset(buf->ReadableBytes());
                return;
            }
            // ---- 请求行：METHOD SP PATH SP HTTP/1.x CRLF ----
            constexpr size_t max_header = 64 * 1024;
            std::string_view input(buf->GetReadPtr(), buf->ReadableBytes());
            auto header = input.substr(0, max_header);
            auto incomplete = [&] {
                if (input.size() >= max_header) conn->Shutdown();
            };
            std::string request_line;
            if (!readLine(header, &request_line))
                return incomplete();

            HttpReq req;
            size_t sp1 = request_line.find(' ');
            size_t sp2 = request_line.find(' ', sp1 + 1);
            if (sp1 == std::string::npos || sp2 == std::string::npos)
            {
                conn->Shutdown(); // 格式错误，直接关连接，不回复（防御恶意扫描）
                return;
            }
            req.method = request_line.substr(0, sp1);
            req.path = request_line.substr(sp1 + 1, sp2 - sp1 - 1);

            // ---- 头部行：Key: Value CRLF ... 空行 CRLF 表示头结束 ----
            size_t content_length = 0;
            bool has_length = false;
            for (;;)
            {
                std::string line;
                if (!readLine(header, &line))
                    return incomplete();

                if (line.empty())
                    break; // 空行 = 头结束标志

                size_t colon = line.find(':');
                if (colon == std::string::npos)
                    continue; // 非标准行，跳过

                std::string key = line.substr(0, colon);
                std::string val = line.substr(colon + 1);
                // 去掉冒号后的前导空格
                size_t nsp = 0;
                while (nsp < val.size() && val[nsp] == ' ')
                    ++nsp;
                if (nsp > 0)
                    val = val.substr(nsp);

                req.headers[key] = val;
                // 合并不区分大小写：Content-Length / content-length 均命中
                if (strcasecmp(key.c_str(), "Content-Length") == 0)
                {
                    auto end = val.data() + val.size();
                    auto [pos, ec] = std::from_chars(val.data(), end, content_length);
                    if (has_length || ec != std::errc{} || pos != end || content_length > 10 * 1024 * 1024)
                        return conn->Shutdown();
                    has_length = true;
                }
                if (strcasecmp(key.c_str(), "Transfer-Encoding") == 0)
                    return conn->Shutdown(); // 不支持 chunked
            }

            size_t header_size = header.data() - input.data();
            if (input.size() - header_size < content_length) return;
            req.body.assign(input.data() + header_size, content_length);
            buf->MoveReadoffset(header_size + content_length);

            conn->SetContext(true);
            if (_blocking && _blocking(req))
            {
                // 每个槽最多一个在途任务，不积压请求体。
                {
                    std::lock_guard<std::mutex> lock(_mutex);
                    if (_stopping) return;
                    for (auto &slot : _slots)
                    {
                        if (slot.busy.exchange(true))
                            continue;
                        slot.loop->TasksInLoop([this, &slot, conn, req = std::move(req)] {
                            HttpResp resp;
                            resp.setContentType("application/json");
                            try { _cb(req, &resp); }
                            catch (...) { resp.status = 500; resp.setBody("{}"); }
                            conn->GetLoop()->TasksInLoop([conn, resp = std::move(resp)] {
                                if (conn->Connected()) sendResponse(conn, resp);
                            });
                            slot.busy = false;
                        });
                        return;
                    }
                }
                HttpResp busy;
                busy.status = 503;
                busy.setContentType("application/json");
                busy.setBody(R"({"error":"backend busy"})");
                return sendResponse(conn, busy);
            }
            // ---- 调用户回调，填充响应 ----
            HttpResp resp;
            resp.setContentType("application/json");
            if (_cb)
                _cb(req, &resp);

            // ---- 组装 HTTP 响应并发送 ----
            sendResponse(conn, resp);
        }

        // 使用 dlmuduo Buffer 组装响应，复用 dlmuduo 的 I/O 写路径。
        // 短连接模式：发完立刻 shutdown。
        // —— API 网关场景下，后端 RPC 调用已经占了连接（RpcClient 连接池），
        //    网关 HTTP 层再做 keep-alive 收益极小（同一客户端短时间内的后续请求
        //    仍需重新走鉴权/限流/路由，无法复用会话状态），徒增 TIME_WAIT 管理复杂度。
        static void sendResponse(const PtrConnection &conn, const HttpResp &resp)
        {
            Buffer buf;

            buf.WritestringAndpush("HTTP/1.1 " + std::to_string(resp.status) + " " +
                                   (resp.status_msg.empty() ? statusMsg(resp.status)
                                                            : resp.status_msg) +
                                   "\r\n");

            for (const auto &[k, v] : resp.headers)
                buf.WritestringAndpush(k + ": " + v + "\r\n");

            buf.WritestringAndpush("Content-Length: " + std::to_string(resp.body.size()) + "\r\n");
            buf.WritestringAndpush("Connection: close\r\n");
            buf.WritestringAndpush("\r\n");
            buf.WritestringAndpush(resp.body);

            conn->Send(buf.GetReadPtr(), buf.ReadableBytes());
            conn->Shutdown();
        }

        static const char *statusMsg(int code)
        {
            switch (code)
            {
            case 200:
                return "OK";
            case 400:
                return "Bad Request";
            case 404:
                return "Not Found";
            case 429:
                return "Too Many Requests";
            case 500:
                return "Internal Server Error";
            case 502:
                return "Bad Gateway";
            case 503:
                return "Service Unavailable";
            default:
                return "Unknown";
            }
        }

        Callback _cb;
        std::function<bool(const HttpReq &)> _blocking;
        std::mutex _mutex;
        bool _stopping = false;
        struct Slot
        {
            std::atomic<bool> busy{false};
            EventLoop *loop = nullptr;
            std::unique_ptr<LoopThread> worker;
        };
        std::array<Slot, 4> _slots;
        TcpServer _server;
    };

} // namespace lcz_gateway
