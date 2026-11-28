/* 全局接口：可选包含。muduo 工程请优先使用上层 include/Logger.hpp，避免重复定义 L_* 宏。 */
#pragma once
#include "utility.hpp"
#include "level.hpp"
#include "message.hpp"
#include "Logformat.hpp"
#include "sink.hpp"
#include "Logger.hpp"
#include "buffer.hpp"
#include "looper.hpp"

namespace lcz {

inline Logger::ptr getLogger(const std::string&name = "root_logger") {
    Logger::ptr logger = LoggerManager::getInstance().getLogger(name.c_str());
    if (logger == nullptr) {
        logger = LoggerManager::getInstance().rootLogger();
    }
    return logger;
}

// 返回引用：日志宏每调用一次都取一次根日志器，按值返回会拷贝 shared_ptr
// （原子 RMW），是热路径开销，并会在多线程间制造伪 happens-before。
inline const Logger::ptr &getrootLogger() {
    return LoggerManager::getInstance().rootLogger();
}

}  // namespace lcz

// 级别检查放在宏里：被关闭的级别不在调用点构造 fmt 的 std::string。
// Logger 的 fmt 形参是 const std::string&，字面量在参数传递时就会分配，
// 函数体内的级别检查只能跳过格式化，跳不过这次堆分配。
#define LCZ_DEBUG(fmt, ...)                                                     \
    do {                                                                        \
        if (lcz::getrootLogger()->shouldLog(lcz::LogLevel::value::DEBUG))       \
            lcz::getrootLogger()->Debug(__FILE__, static_cast<size_t>(__LINE__), \
                                        fmt, ##__VA_ARGS__);                    \
    } while (0)
#define LCZ_INFO(fmt, ...)                                                      \
    do {                                                                        \
        if (lcz::getrootLogger()->shouldLog(lcz::LogLevel::value::INFO))        \
            lcz::getrootLogger()->Info(__FILE__, static_cast<size_t>(__LINE__),  \
                                       fmt, ##__VA_ARGS__);                     \
    } while (0)
#define LCZ_WARN(fmt, ...)                                                      \
    do {                                                                        \
        if (lcz::getrootLogger()->shouldLog(lcz::LogLevel::value::WARN))        \
            lcz::getrootLogger()->Warn(__FILE__, static_cast<size_t>(__LINE__),  \
                                       fmt, ##__VA_ARGS__);                     \
    } while (0)
#define LCZ_ERROR(fmt, ...)                                                     \
    do {                                                                        \
        if (lcz::getrootLogger()->shouldLog(lcz::LogLevel::value::ERROR))       \
            lcz::getrootLogger()->Error(__FILE__, static_cast<size_t>(__LINE__), \
                                        fmt, ##__VA_ARGS__);                    \
    } while (0)
#define LCZ_FATAL(fmt, ...)                                                     \
    do {                                                                        \
        if (lcz::getrootLogger()->shouldLog(lcz::LogLevel::value::FATAL))       \
            lcz::getrootLogger()->Fatal(__FILE__, static_cast<size_t>(__LINE__), \
                                        fmt, ##__VA_ARGS__);                    \
    } while (0)
