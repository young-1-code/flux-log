#pragma once
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>
#include "config.hpp"
#include "detail/log_item.hpp"
#include "detail/mpmc_queue.hpp"
#include "detail/symbol_table.hpp"
#include "formatter.hpp"
#include "logger.hpp"
#include "sink.hpp"

namespace flux::detail {
struct ProducerSlot {
    alignas(64) std::atomic_uint8_t active{0};
    std::atomic_bool in_use{false};
};

// 全局状态由 registry 持有；lifecycle_mutex 串行化 init/shutdown，m 保护 logger 表与 sink 元数据。
struct State {
    std::mutex lifecycle_mutex;
    std::mutex m;
    std::mutex slots_mutex;
    std::vector<std::shared_ptr<ProducerSlot>> producer_slots;
    alignas(64) std::atomic_bool running{false};
    std::atomic_bool stopping{false};
    std::atomic_bool producers_drained{false};
    std::atomic_bool abandon_queue{false};
    flux::Config cfg;
    SymbolTable names, files;
    std::unordered_map<std::string, std::unique_ptr<flux::Logger>> loggers;
    mpmc_bounded_queue<LogItem> q;
    std::vector<std::shared_ptr<flux::Sink>> sinks;
    std::unique_ptr<flux::Formatter> fmt;
    std::thread worker;
    struct AtomicStats {
        alignas(64) std::atomic_uint64_t accepted{0};
        alignas(64) std::atomic_uint64_t queue_dropped{0};
        alignas(64) std::atomic_uint64_t sink_filtered{0};
        alignas(64) std::atomic_uint64_t shutdown_abandoned{0}, format_failed{0};
        std::atomic_uint64_t oversize_truncated{0}, metadata_truncated{0}, sink_failed{0};
        std::atomic_uint64_t pre_init{0}, post_shutdown{0}, flushes{0};
    } at;
    std::unique_ptr<std::atomic_uint64_t[]> persisted;
    std::size_t persisted_size{0};
    alignas(64) std::atomic_uint64_t flush_requested{0};
    std::mutex flush_mutex;
    std::condition_variable flush_cv;
    std::uint64_t flush_completed{0};
    bool backend_stopped{true};

    ~State();
};

State& state();
std::shared_ptr<ProducerSlot> acquire_producer_slot(State& s);
void shutdown_state(State& s, std::chrono::milliseconds timeout) noexcept;
void backend_loop();
std::unique_ptr<flux::Formatter> make_fast_default_formatter(SymbolTable* names, SymbolTable* files);
}  // namespace flux::detail
