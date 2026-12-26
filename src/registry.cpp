#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdio>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>
#include "detail/state.hpp"
#include "registry.hpp"

namespace flux::detail {
State::~State()
{
    if (running.load(std::memory_order_acquire) || worker.joinable()) {
        std::fputs("flux-log warning: shutdown() was not called before exit; performing best-effort flush\n", stderr);
        shutdown_state(*this, std::chrono::seconds(5));
    }
}

State& state()
{
    static State s;
    return s;
}

std::shared_ptr<ProducerSlot> acquire_producer_slot(State& s)
{
    std::lock_guard lock(s.slots_mutex);
    for (auto& slot : s.producer_slots) {
        bool expected = false;
        if (slot->in_use.compare_exchange_strong(expected, true, std::memory_order_acq_rel)) {
            return slot;
        }
    }
    auto slot = std::make_shared<ProducerSlot>();
    slot->in_use.store(true, std::memory_order_relaxed);
    s.producer_slots.push_back(slot);
    return slot;
}

void shutdown_state(State& s, std::chrono::milliseconds timeout) noexcept
{
    try {
        std::lock_guard lifecycle_lock(s.lifecycle_mutex);
        if (!s.running.load(std::memory_order_acquire) && !s.worker.joinable()) return;
        s.stopping.store(true, std::memory_order_seq_cst);
        s.running.store(false, std::memory_order_seq_cst);

        // 等待所有已进入提交阶段的生产者离开 emit()，之后队列不再有并发写入。
        std::vector<std::shared_ptr<ProducerSlot>> slots;
        {
            std::lock_guard lock(s.slots_mutex);
            slots = s.producer_slots;
        }
        for (const auto& slot : slots) {
            while (slot->active.load(std::memory_order_seq_cst) != 0)
                std::this_thread::yield();
        }

        s.producers_drained.store(true, std::memory_order_release);
        s.q.notify();

        const auto clamped = std::max(timeout, std::chrono::milliseconds(0));
        const auto deadline = std::chrono::steady_clock::now() + clamped;
        {
            std::unique_lock lock(s.flush_mutex);
            s.flush_cv.wait_until(lock, deadline, [&] { return s.backend_stopped; });
            if (!s.backend_stopped) {
                s.abandon_queue.store(true, std::memory_order_release);
                s.q.notify();
            }
        }
        if (s.worker.joinable()) s.worker.join();
    } catch (...) {
        if (s.worker.joinable()) s.worker.join();
    }
}
}  // namespace flux::detail

namespace flux {
void init(Config c)
{
    if (c.sinks.empty()) throw std::invalid_argument("at least one sink required");
    for (const auto& sink : c.sinks) {
        if (!sink) throw std::invalid_argument("sink must not be null");
    }
    if (c.queue_items < 2 || (c.queue_items & (c.queue_items - 1)))
        throw std::invalid_argument("queue_items must be power of two");
    if (c.flush_interval.count() < 0) throw std::invalid_argument("flush_interval must be non-negative");

    auto& s = detail::state();
    std::lock_guard lifecycle_lock(s.lifecycle_mutex);
    if (s.running.load(std::memory_order_acquire) || s.worker.joinable())
        throw std::logic_error("already initialized");

    auto formatter = c.pattern.empty() ? detail::make_fast_default_formatter(&s.names, &s.files)
                                       : make_pattern_formatter(c.pattern, &s.names, &s.files);

    {
        std::lock_guard lock(s.m);
        s.cfg = std::move(c);
        s.q.reset(s.cfg.queue_items);
        s.sinks = s.cfg.sinks;
        s.persisted_size = s.sinks.size();
        s.persisted = std::make_unique<std::atomic_uint64_t[]>(s.persisted_size);
        for (std::size_t i = 0; i < s.persisted_size; ++i)
            s.persisted[i].store(0, std::memory_order_relaxed);
        s.fmt = std::move(formatter);
    }

    {
        std::lock_guard lock(s.flush_mutex);
        s.flush_requested.store(0, std::memory_order_relaxed);
        s.flush_completed = 0;
        s.backend_stopped = false;
    }
    s.abandon_queue.store(false, std::memory_order_relaxed);
    s.producers_drained.store(false, std::memory_order_relaxed);
    s.stopping.store(false, std::memory_order_relaxed);
    s.running.store(true, std::memory_order_release);
    s.worker = std::thread(detail::backend_loop);
}

Logger& get(std::string_view n)
{
    auto& s = detail::state();
    std::lock_guard l(s.m);
    auto it = s.loggers.find(std::string(n));
    if (it != s.loggers.end()) return *it->second;
    auto p = std::make_unique<Logger>();
    p->name_ = n;
    p->name_id_ = s.names.intern(p->name_);
    auto& x = *p;
    s.loggers.emplace(p->name_, std::move(p));
    return x;
}

void flush(std::chrono::milliseconds timeout)
{
    auto& s = detail::state();
    std::unique_lock lock(s.flush_mutex);
    if (s.backend_stopped || !s.running.load(std::memory_order_acquire)) return;
    const auto target = s.flush_requested.fetch_add(1, std::memory_order_acq_rel) + 1;
    s.q.notify();
    const auto clamped = std::max(timeout, std::chrono::milliseconds(0));
    s.flush_cv.wait_for(lock, clamped, [&] { return s.flush_completed >= target || s.backend_stopped; });
}

void shutdown(std::chrono::milliseconds timeout)
{
    detail::shutdown_state(detail::state(), timeout);
}

Stats stats()
{
    auto& s = detail::state();
    Stats out;
    out.accepted = s.at.accepted.load(std::memory_order_relaxed);
    out.queue_dropped = s.at.queue_dropped.load(std::memory_order_relaxed);
    out.shutdown_abandoned = s.at.shutdown_abandoned.load(std::memory_order_relaxed);
    out.format_failed = s.at.format_failed.load(std::memory_order_relaxed);
    out.oversize_truncated = s.at.oversize_truncated.load(std::memory_order_relaxed);
    out.metadata_truncated = s.at.metadata_truncated.load(std::memory_order_relaxed);
    out.sink_filtered = s.at.sink_filtered.load(std::memory_order_relaxed);
    out.sink_failed = s.at.sink_failed.load(std::memory_order_relaxed);
    out.pre_init = s.at.pre_init.load(std::memory_order_relaxed);
    out.post_shutdown = s.at.post_shutdown.load(std::memory_order_relaxed);
    out.flushes = s.at.flushes.load(std::memory_order_relaxed);
    std::lock_guard lock(s.m);
    for (std::size_t i = 0; i < s.sinks.size(); ++i)
        out.persisted[s.sinks[i]->name()] = s.persisted[i].load(std::memory_order_relaxed);
    return out;
}
}  // namespace flux
