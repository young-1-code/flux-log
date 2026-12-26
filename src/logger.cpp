#if defined(__linux__)
#include <unistd.h>
#endif
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <functional>
#include <memory>
#include <source_location>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include "detail/state.hpp"
#include "logger.hpp"

namespace {
std::uint32_t current_thread_id() noexcept
{
#if defined(__linux__)
    return static_cast<std::uint32_t>(::gettid());
#else
    // macOS and other POSIX targets do not expose Linux's gettid(). A stable
    // process-local hash is sufficient for log correlation and avoids a
    // platform-specific syscall on the producer hot path.
    return static_cast<std::uint32_t>(std::hash<std::thread::id>{}(std::this_thread::get_id()));
#endif
}

std::string_view file_basename(std::string_view s) noexcept
{
    auto p = s.find_last_of("/\\");
    return s.substr(p == std::string_view::npos ? 0 : p + 1);
}

struct ThreadSlotGuard {
    std::shared_ptr<flux::detail::ProducerSlot> slot;
    ThreadSlotGuard() : slot(flux::detail::acquire_producer_slot(flux::detail::state())) {}
    ~ThreadSlotGuard()
    {
        if (slot) {
            slot->active.store(0, std::memory_order_release);
            slot->in_use.store(false, std::memory_order_release);
        }
    }
};

struct ActiveProducerScope {
    flux::detail::ProducerSlot* slot;
    explicit ActiveProducerScope(flux::detail::ProducerSlot* p) noexcept : slot(p)
    {
        if (slot) slot->active.store(1, std::memory_order_seq_cst);
    }
    void release() noexcept
    {
        if (slot) {
            slot->active.store(0, std::memory_order_release);
            slot = nullptr;
        }
    }
    ~ActiveProducerScope() noexcept { release(); }
};
}  // namespace

namespace flux::detail {
void record_format_failed() noexcept
{
    auto& s = state();
    s.at.format_failed.fetch_add(1, std::memory_order_relaxed);
}

void emit(Logger& logger, Level lvl, std::source_location loc, std::string_view msg, bool truncated) noexcept
{
    try {
        auto& s = state();
        bool oversize = truncated;
        if (msg.size() > 65535) [[unlikely]] {
            oversize = true;
            msg = msg.substr(0, 65535);
        }
        if (oversize) [[unlikely]] {
            s.at.oversize_truncated.fetch_add(1, std::memory_order_relaxed);
        }
        LogItem i;
        i.level = lvl;
        i.ns = std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::system_clock::now().time_since_epoch())
                   .count();
        thread_local std::uint32_t cached_tid = current_thread_id();
        i.tid = cached_tid;
        i.name_id = logger.name_id_;
        thread_local const char* cached_file = nullptr;
        thread_local std::uint16_t cached_file_id = 0;
        if (loc.file_name() != cached_file) [[unlikely]] {
            cached_file = loc.file_name();
            cached_file_id = s.files.intern(file_basename(loc.file_name()));
        }
        i.file_id = cached_file_id;
        i.line = loc.line();
        i.text_len = static_cast<std::uint16_t>(msg.size());
        if (msg.size() <= 256) [[likely]] {
            if (!msg.empty()) std::memcpy(i.text, msg.data(), msg.size());
        } else {
            i.spill = std::make_unique<char[]>(msg.size());
            std::memcpy(i.spill.get(), msg.data(), msg.size());
        }
        thread_local ThreadSlotGuard slot_guard;
        ActiveProducerScope active_scope(slot_guard.slot.get());
        for (;;) {
            if (!s.running.load(std::memory_order_seq_cst)) [[unlikely]] {
                active_scope.release();
                if (s.stopping.load(std::memory_order_acquire))
                    s.at.post_shutdown.fetch_add(1, std::memory_order_relaxed);
                else
                    s.at.pre_init.fetch_add(1, std::memory_order_relaxed);
                std::fwrite(msg.data(), 1, msg.size(), stderr);
                std::fputc('\n', stderr);
                return;
            }
            if (s.q.try_push(std::move(i))) [[likely]] {
                active_scope.release();
                s.at.accepted.fetch_add(1, std::memory_order_relaxed);
                return;
            }
            if (logger.policy_.load(std::memory_order_relaxed) == OverflowPolicy::DropNewest) {
                active_scope.release();
                s.at.queue_dropped.fetch_add(1, std::memory_order_relaxed);
                return;
            }
            std::this_thread::yield();
        }
    } catch (...) {
        auto& s = state();
        s.at.format_failed.fetch_add(1, std::memory_order_relaxed);
    }
}
}  // namespace flux::detail
