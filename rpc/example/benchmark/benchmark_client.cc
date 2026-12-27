#include "log_system/lcz_log.h" // dlmuduo 自带的日志库（与 lcz 是两套）
#include "src/client/rpc_client.hpp"
#include "src/client/selection_profile.hpp"
#include "src/general/message.hpp"
#include "src/general/metrics_server.hpp"
#include "rpc_envelope.pb.h"
#include <chrono>
#include <thread>
#include <vector>
#include <algorithm>
#include <iomanip>
#include <cmath>
#include <cstdint>
#include <iostream>
#include <string>

using namespace lcz_rpc::proto;

class BenchmarkStats {
public:
    std::vector<double> latencies;
    int success_count = 0;
    int fail_count = 0;
    std::chrono::steady_clock::time_point start_time;
    std::chrono::steady_clock::time_point end_time;
    std::string echo_payload = "benchmark";  // echo 的 payload，可设为大字符串以对比 JSON/Proto

    void record(double latency_us, bool success) {
        if (success) {
            latencies.push_back(latency_us);
            success_count++;
        } else {
            fail_count++;
        }
    }

    void print() {
        if (latencies.empty()) {
            std::cout << "没有成功的请求" << std::endl;
            return;
        }
        std::sort(latencies.begin(), latencies.end());
        auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(
            end_time - start_time).count();
        double total_requests = success_count + fail_count;
        double qps = (success_count * 1000.0) / duration;
        double sum = 0;
        for (double lat : latencies) sum += lat;
        double avg = sum / latencies.size();
        size_t p50_idx = latencies.size() * 0.5;
        size_t p90_idx = latencies.size() * 0.9;
        size_t p95_idx = latencies.size() * 0.95;
        size_t p99_idx  = latencies.size() * 0.99;
        size_t p999_idx = latencies.size() * 0.999;
        double p50  = latencies[p50_idx];
        double p90  = latencies[p90_idx];
        double p95  = latencies[p95_idx];
        double p99  = latencies[p99_idx];
        double p999 = latencies[p999_idx];
        double min_lat = latencies[0];
        double max_lat = latencies[latencies.size() - 1];

        std::cout << "\n========== 性能测试结果（Protobuf 序列化）==========" << std::endl;
        std::cout << "总请求数: " << total_requests << std::endl;
        std::cout << "成功请求: " << success_count << std::endl;
        std::cout << "失败请求: " << fail_count << std::endl;
        std::cout << "成功率: " << std::fixed << std::setprecision(2)
                  << (success_count / total_requests * 100) << "%" << std::endl;
        std::cout << "测试时长: " << duration << " ms" << std::endl;
        std::cout << "QPS: " << std::fixed << std::setprecision(2) << qps << std::endl;
        std::cout << "\n延迟统计 (微秒):" << std::endl;
        std::cout << "  最小值: " << std::fixed << std::setprecision(2) << min_lat << " us" << std::endl;
        std::cout << "  平均值: " << std::fixed << std::setprecision(2) << avg   << " us" << std::endl;
        std::cout << "  P50:    " << std::fixed << std::setprecision(2) << p50  << " us" << std::endl;
        std::cout << "  P90:    " << std::fixed << std::setprecision(2) << p90  << " us" << std::endl;
        std::cout << "  P95:    " << std::fixed << std::setprecision(2) << p95  << " us" << std::endl;
        std::cout << "  P99:    " << std::fixed << std::setprecision(2) << p99  << " us" << std::endl;
        std::cout << "  P999:   " << std::fixed << std::setprecision(2) << p999 << " us" << std::endl;
        std::cout << "  最大值: " << std::fixed << std::setprecision(2) << max_lat << " us" << std::endl;
        std::cout << "==================================\n" << std::endl;
    }
};

// 根据 method 执行一次 call_proto 并返回是否成功（用于统计延迟）
template<typename Req, typename Resp>
bool call_proto_once(lcz_rpc::client::RpcClient& client, const std::string& method,
                     const Req& req, Resp* resp) {
    return client.call_proto<Req, Resp>(method, req, resp);
}

// 单线程测试
void single_thread_test(lcz_rpc::client::RpcClient& client, const std::string& method,
                        int requests, BenchmarkStats& stats) {
    stats.start_time = std::chrono::steady_clock::now();
    if (method == "add") {
        AddRequest req;
        req.set_num1(10);
        req.set_num2(20);
        for (int i = 0; i < requests; ++i) {
            auto start = std::chrono::steady_clock::now();
            AddResponse resp;
            bool success = client.call_proto<AddRequest, AddResponse>("add", req, &resp);
            auto end = std::chrono::steady_clock::now();
            stats.record(std::chrono::duration_cast<std::chrono::microseconds>(end - start).count(), success);
        }
    } else if (method == "echo") {
        EchoRequest req;
        req.set_data(stats.echo_payload);  // 可为大字符串，见 main 中设置
        for (int i = 0; i < requests; ++i) {
            auto start = std::chrono::steady_clock::now();
            EchoResponse resp;
            bool success = client.call_proto<EchoRequest, EchoResponse>("echo", req, &resp);
            auto end = std::chrono::steady_clock::now();
            stats.record(std::chrono::duration_cast<std::chrono::microseconds>(end - start).count(), success);
        }
    } else if (method == "heavy_compute") {
        HeavyRequest req;
        req.set_value(1000);
        for (int i = 0; i < requests; ++i) {
            auto start = std::chrono::steady_clock::now();
            HeavyResponse resp;
            bool success = client.call_proto<HeavyRequest, HeavyResponse>("heavy_compute", req, &resp);
            auto end = std::chrono::steady_clock::now();
            stats.record(std::chrono::duration_cast<std::chrono::microseconds>(end - start).count(), success);
        }
    }
    stats.end_time = std::chrono::steady_clock::now();
}

// 多线程测试
void multi_thread_test(lcz_rpc::client::RpcClient& client, const std::string& method,
                      int total_requests, int thread_count, BenchmarkStats& stats,
                      int duration_sec,
                      const std::vector<lcz_rpc::client::RpcClient::ptr>& clients) {
    int requests_per_thread = (duration_sec > 0) ? 99999999 : total_requests / thread_count;
    auto deadline = (duration_sec > 0)
        ? std::chrono::steady_clock::now() + std::chrono::seconds(duration_sec)
        : std::chrono::steady_clock::time_point::max();
    std::vector<std::thread> threads;
    std::vector<BenchmarkStats> thread_stats(thread_count);
    std::mutex print_mtx;
    std::atomic<int64_t> total_qps{0};
    std::atomic<int64_t> total_lat_us{0};
    auto report_start = std::chrono::steady_clock::now();

    auto clientFor = [&](int t) -> lcz_rpc::client::RpcClient& {
        return t == 0 || clients.empty() ? client : *clients[t - 1];
    };
    auto run_add = [&](int t) {
        AddRequest req; req.set_num1(10); req.set_num2(20);
        int batch = 0; double bl = 0; auto next = std::chrono::steady_clock::now() + std::chrono::seconds(1);
        for (int i = 0; i < requests_per_thread; ++i) {
            auto t1 = std::chrono::steady_clock::now();
            if (duration_sec > 0 && t1 >= deadline) break;
            AddResponse resp;
            bool ok = clientFor(t).call_proto<AddRequest, AddResponse>("add", req, &resp);
            auto t2 = std::chrono::steady_clock::now();
            double lat = std::chrono::duration_cast<std::chrono::microseconds>(t2-t1).count();
            thread_stats[t].record(lat, ok);
            if (duration_sec > 0) { total_qps++; total_lat_us += static_cast<int64_t>(lat); }
        }
    };
    auto run_echo = [&](int t) {
        EchoRequest req; req.set_data(stats.echo_payload);
        int batch = 0; double bl = 0; auto next = std::chrono::steady_clock::now() + std::chrono::seconds(1);
        for (int i = 0; i < requests_per_thread; ++i) {
            auto t1 = std::chrono::steady_clock::now();
            if (duration_sec > 0 && t1 >= deadline) break;
            EchoResponse resp;
            bool ok = clientFor(t).call_proto<EchoRequest, EchoResponse>("echo", req, &resp);
            auto t2 = std::chrono::steady_clock::now();
            double lat = std::chrono::duration_cast<std::chrono::microseconds>(t2-t1).count();
            thread_stats[t].record(lat, ok);
            if (duration_sec > 0) { total_qps++; total_lat_us += static_cast<int64_t>(lat); }
        }
    };
    auto run_heavy = [&](int t) {
        HeavyRequest req; req.set_value(1000);
        for (int i = 0; i < requests_per_thread; ++i) {
            auto t1 = std::chrono::steady_clock::now();
            if (duration_sec > 0 && t1 >= deadline) break;
            HeavyResponse resp;
            bool ok = clientFor(t).call_proto<HeavyRequest, HeavyResponse>("heavy_compute", req, &resp);
            auto t2 = std::chrono::steady_clock::now();
            thread_stats[t].record(std::chrono::duration_cast<std::chrono::microseconds>(t2-t1).count(), ok);
        }
    };

    stats.start_time = std::chrono::steady_clock::now();
    for (int t = 0; t < thread_count; ++t) {
        if (method == "add") threads.emplace_back(run_add, t);
        else if (method == "echo") threads.emplace_back(run_echo, t);
        else threads.emplace_back(run_heavy, t);
    }

    // 每秒打印聚合 QPS（仅 duration 模式）
    if (duration_sec > 0) {
        while (std::chrono::steady_clock::now() < deadline) {
            sleep(1);
            int64_t qps = total_qps.exchange(0);
            int64_t lat_sum = total_lat_us.exchange(0);
            int avg_lat = qps > 0 ? static_cast<int>(lat_sum / qps) : 0;
            std::cout << "Sending EchoRequest at qps=" << qps
                      << " latency=" << avg_lat << std::endl;
        }
    }

    for (auto& th : threads) th.join();
    stats.end_time = std::chrono::steady_clock::now();
    for (auto& ts : thread_stats) {
        stats.success_count += ts.success_count;
        stats.fail_count += ts.fail_count;
        stats.latencies.insert(stats.latencies.end(), ts.latencies.begin(), ts.latencies.end());
    }
}

// 吞吐量测试
void throughput_test(lcz_rpc::client::RpcClient& client, const std::string& method,
                     int duration_seconds, BenchmarkStats& stats) {
    auto end_time = std::chrono::steady_clock::now() + std::chrono::seconds(duration_seconds);
    stats.start_time = std::chrono::steady_clock::now();
    if (method == "add") {
        AddRequest req;
        req.set_num1(10);
        req.set_num2(20);
        while (std::chrono::steady_clock::now() < end_time) {
            auto start = std::chrono::steady_clock::now();
            AddResponse resp;
            bool ok = client.call_proto<AddRequest, AddResponse>("add", req, &resp);
            stats.record(std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::steady_clock::now() - start).count(), ok);
        }
    } else if (method == "echo") {
        EchoRequest req;
        req.set_data(stats.echo_payload);
        while (std::chrono::steady_clock::now() < end_time) {
            auto start = std::chrono::steady_clock::now();
            EchoResponse resp;
            bool ok = client.call_proto<EchoRequest, EchoResponse>("echo", req, &resp);
            stats.record(std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::steady_clock::now() - start).count(), ok);
        }
    } else if (method == "heavy_compute") {
        HeavyRequest req;
        req.set_value(1000);
        while (std::chrono::steady_clock::now() < end_time) {
            auto start = std::chrono::steady_clock::now();
            HeavyResponse resp;
            bool ok = client.call_proto<HeavyRequest, HeavyResponse>("heavy_compute", req, &resp);
            stats.record(std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::steady_clock::now() - start).count(), ok);
        }
    }
    stats.end_time = std::chrono::steady_clock::now();
}

int main(int argc, char* argv[])
{
    lcz::LoggerManager::getInstance().rootLogger()->setLevel(lcz::LogLevel::value::FATAL);
    // dlmuduo 的 root logger 与 lcz 是两套，默认 DEBUG：事件循环每次 Poll 都打
    // 一行调试日志（且不带换行），格式化与写出的 CPU 会混进压测结果。
    dlmuduo::LoggerManager::getInstance().rootLogger()->setLevel(dlmuduo::LogLevel::value::FATAL);

    std::string test_type = "single";
    std::string method = "add";
    int requests = 10000;
    int threads = 4;
    int duration = 10;
    bool use_discover = false;
    std::string server_ip = "127.0.0.1";
    int server_port = 8889;
    int registry_port = 8080;
    int payload_size = 0;  // echo 时若 >0 则使用该字节数的大 payload，用于对比 JSON/Proto
    int metrics_port = 0;  // >0 则在该端口暴露客户端 /metrics（rpc_client_* 指标）

    if (argc > 1) test_type = argv[1];
    if (argc > 2) method = argv[2];
    if (argc > 3) requests = std::atoi(argv[3]);
    if (argc > 4) threads = std::atoi(argv[4]);
    if (argc > 5) duration = std::atoi(argv[5]);
    if (argc > 6 && strlen(argv[6]) > 0) use_discover = std::atoi(argv[6]) != 0;
    if (argc > 7 && strlen(argv[7]) > 0) server_ip = argv[7];
    if (argc > 8 && strlen(argv[8]) > 0) server_port = std::atoi(argv[8]);
    if (argc > 9 && strlen(argv[9]) > 0) registry_port = std::atoi(argv[9]);
    if (argc > 10 && strlen(argv[10]) > 0) payload_size = std::atoi(argv[10]);
    if (argc > 11 && strlen(argv[11]) > 0) metrics_port = std::atoi(argv[11]);

    if (metrics_port > 0) {
        lcz_rpc::metrics::MetricHooks::onServerStart(0);  // uptime 起点
        lcz_rpc::metrics::MetricsServer::start(metrics_port);
        std::cout << "客户端 Prometheus /metrics → http://localhost:" << metrics_port << "/metrics" << std::endl;
    }

    BenchmarkStats stats;
    if (method == "echo" && payload_size > 0)
        stats.echo_payload.assign(static_cast<size_t>(payload_size), 'x');

    std::cout << "========== RPC 性能测试（默认 Protobuf）==========" << std::endl;
    if (method == "echo" && payload_size > 0)
        std::cout << "方法名: " << method << "，payload 大小: " << payload_size << " 字节（大 payload 对比）" << std::endl;
    std::cout << "测试类型: " << test_type << std::endl;
    std::cout << "方法名: " << method << std::endl;
    std::cout << "服务器: " << server_ip << ":" << server_port << std::endl;
    std::cout << "使用服务发现: " << (use_discover ? "是" : "否") << std::endl;

    // 负载均衡策略（只在服务发现模式下生效）：
    // LCZ_LB_STRATEGY=round_robin|random|source_hash|lowest_load|consistent_hash
    lcz_rpc::LoadBalanceStrategy lb_strategy = lcz_rpc::LoadBalanceStrategy::ROUND_ROBIN;
    std::string lb_name = "round_robin";
    if (const char *env = std::getenv("LCZ_LB_STRATEGY")) {
        std::string s(env);
        if (s == "random")               { lb_strategy = lcz_rpc::LoadBalanceStrategy::RANDOM;          lb_name = s; }
        else if (s == "source_hash")     { lb_strategy = lcz_rpc::LoadBalanceStrategy::SOURCE_HASH;     lb_name = s; }
        else if (s == "lowest_load")     { lb_strategy = lcz_rpc::LoadBalanceStrategy::LOWEST_LOAD;     lb_name = s; }
        else if (s == "consistent_hash") { lb_strategy = lcz_rpc::LoadBalanceStrategy::CONSISTENT_HASH; lb_name = s; }
    }
    std::cout << "负载均衡策略: " << lb_name << std::endl;

    lcz_rpc::client::RpcClient client(use_discover, server_ip, use_discover ? registry_port : server_port);
    client.setloadbalanceStrategy(lb_strategy);
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    // 测试连接
    AddRequest test_req;
    test_req.set_num1(1);
    test_req.set_num2(1);
    AddResponse test_resp;
    if (!client.call_proto<AddRequest, AddResponse>("add", test_req, &test_resp)) {
        std::cerr << "无法连接到服务器或服务不可用" << std::endl;
        std::cerr << "请确保服务端已启动在 " << server_ip << ":" << server_port << std::endl;
        return -1;
    }
    std::cout << "连接成功，开始性能测试..." << std::endl;

    if (test_type == "single") {
        std::cout << "单线程测试，请求数: " << requests << std::endl;
        single_thread_test(client, method, requests, stats);
    } else if (test_type == "steady") {
        // 稳态测试：跑 duration 秒，每秒输出一行（对齐 brpc 格式）
        std::cout << "稳态测试，持续 " << duration << " 秒" << std::endl;
        int batch_count = 0; double batch_lat = 0;
        auto report_next = std::chrono::steady_clock::now() + std::chrono::seconds(1);
        auto deadline    = report_next + std::chrono::seconds(duration - 1);
        stats.start_time = std::chrono::steady_clock::now();
        if (method == "echo") {
            EchoRequest req; req.set_data(stats.echo_payload);
            while (std::chrono::steady_clock::now() < deadline) {
                auto t1 = std::chrono::steady_clock::now();
                EchoResponse resp;
                bool ok = client.call_proto<EchoRequest, EchoResponse>("echo", req, &resp);
                auto t2 = std::chrono::steady_clock::now();
                double lat = std::chrono::duration_cast<std::chrono::microseconds>(t2-t1).count();
                stats.record(lat, ok);
                batch_count++; batch_lat += lat;
                if (t2 >= report_next) {
                    std::cout << "Sending EchoRequest at qps=" << batch_count
                              << " latency=" << static_cast<int>(batch_lat/batch_count) << std::endl;
                    batch_count = 0; batch_lat = 0;
                    report_next = t2 + std::chrono::seconds(1);
                }
            }
        } else {
            AddRequest req; req.set_num1(10); req.set_num2(20);
            while (std::chrono::steady_clock::now() < deadline) {
                auto t1 = std::chrono::steady_clock::now();
                AddResponse resp;
                bool ok = client.call_proto<AddRequest, AddResponse>("add", req, &resp);
                auto t2 = std::chrono::steady_clock::now();
                double lat = std::chrono::duration_cast<std::chrono::microseconds>(t2-t1).count();
                stats.record(lat, ok);
                batch_count++; batch_lat += lat;
                if (t2 >= report_next) {
                    std::cout << "Sending EchoRequest at qps=" << batch_count
                              << " latency=" << static_cast<int>(batch_lat/batch_count) << std::endl;
                    batch_count = 0; batch_lat = 0;
                    report_next = t2 + std::chrono::seconds(1);
                }
            }
        }
        stats.end_time = std::chrono::steady_clock::now();
    } else if (test_type == "multi") {
        std::cout << "多线程测试，线程数: " << threads << ", 总请求数: " << requests << std::endl;
        // 末尾传 per-thread 时，每个线程独占一条连接；默认仍共享一个客户端。
        std::vector<lcz_rpc::client::RpcClient::ptr> clients;
        if (argc > 12 && std::string(argv[12]) == "per-thread") {
            for (int i = 1; i < threads; ++i)
                clients.push_back(std::make_shared<lcz_rpc::client::RpcClient>(
                    use_discover, server_ip, use_discover ? registry_port : server_port));
        }
        std::cout << "TCP clients: " << clients.size() + 1 << std::endl;
        multi_thread_test(client, method, requests, threads, stats, duration, clients);
    } else if (test_type == "throughput") {
        std::cout << "吞吐量测试，持续时间: " << duration << " 秒" << std::endl;
        throughput_test(client, method, duration, stats);
    } else {
        std::cerr << "未知的测试类型: " << test_type << std::endl;
        std::cerr << "支持的类型: single, multi, throughput, steady" << std::endl;
        return -1;
    }

    stats.print();

    // 选主机在位采样：回答「getCandidates 占端到端多少」，
    // 而不是拿 MethodHost::selectHost 的单函数微基准外推。
    if (lcz_rpc::profile::selectionProfileEnabled())
    {
        const auto samples = lcz_rpc::profile::takeSelectionSamples();
        const auto sel = lcz_rpc::profile::summarizeSelectionSamples(samples);
        std::cout << "========== 选主机耗时占比（LCZ_PROFILE_SELECTION）==========" << std::endl;
        std::cout << "模式: " << (use_discover
                    ? "服务发现（每请求 serviceDiscover：锁 + map 查找 + selectHosts）"
                    : "直连（getCandidates 只填一个候选）")
                  << "，策略: " << lb_name << std::endl;
        std::cout << "采样次数: " << sel.count << "（对比成功请求 " << stats.success_count << "）" << std::endl;
        if (sel.count == 0)
        {
            std::cout << "未采到样本：getCandidates 采样点没被执行" << std::endl;
        }
        else
        {
            std::cout << std::fixed << std::setprecision(1)
                      << "选主机延迟 (ns): mean=" << sel.mean_ns
                      << " P50=" << sel.p50_ns
                      << " P90=" << sel.p90_ns
                      << " P99=" << sel.p99_ns
                      << " max=" << sel.max_ns << std::endl;
            // 与延迟统计同口径：stats.latencies 是微秒且 print() 已排序
            if (!stats.latencies.empty())
            {
                const auto &total = stats.latencies;
                size_t p99_idx = total.size() * 0.99;
                if (p99_idx >= total.size()) p99_idx = total.size() - 1;
                double total_sum_ns = 0;
                for (double us : total) total_sum_ns += us * 1000.0;
                const double total_p99_ns = total[p99_idx] * 1000.0;
                const double share_sum = sel.sum_ns / total_sum_ns * 100.0;
                const double share_p99 = sel.p99_ns / total_p99_ns * 100.0;
                std::cout << std::setprecision(3)
                          << "占总耗时: sum(selection)/sum(total)=" << share_sum << "%"
                          << "  P99(selection)/P99(total)=" << share_p99 << "%" << std::endl;
            }
        }
        std::cout << "==================================\n" << std::endl;
    }

    if (metrics_port > 0)
        lcz_rpc::metrics::MetricsServer::stop();  // join 静态线程，否则析构时 std::terminate
    return 0;
}
