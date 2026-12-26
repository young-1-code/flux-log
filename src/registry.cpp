#include <atomic>
#include <chrono>
#include <cstddef>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include "detail/state.hpp"
#include "registry.hpp"

namespace flux::detail {
State& state()
{
    static State s;
    return s;
}
}  // namespace flux::detail

namespace flux {
void init(Config c)
{
    if (c.sinks.empty()) throw std::invalid_argument("at least one sink required");
    if (c.queue_items < 2 || (c.queue_items & (c.queue_items - 1)))
        throw std::invalid_argument("queue_items must be power of two");
    auto& s = detail::state();
    std::lock_guard l(s.m);
    if (s.running) throw std::logic_error("already initialized");
    s.cfg = std::move(c);
    s.q.reset(s.cfg.queue_items);
    s.sinks = s.cfg.sinks;
    s.persisted_size = s.sinks.size();
    s.persisted = std::make_unique<std::atomic_uint64_t[]>(s.persisted_size);
    for (std::size_t i = 0; i < s.persisted_size; ++i)
        s.persisted[i].store(0);
    if (s.cfg.pattern.empty())
        s.fmt = detail::make_fast_default_formatter(&s.names, &s.files);
    else
        s.fmt = make_pattern_formatter(s.cfg.pattern, &s.names, &s.files);
    s.stopping = false;
    s.running = true;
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

void flush(std::chrono::milliseconds)
{
    auto& s = detail::state();
    std::lock_guard l(s.m);
    for (auto& k : s.sinks)
        k->flush();
    s.at.flushes++;
}

void shutdown(std::chrono::milliseconds timeout)
{
    auto& s = detail::state();
    {
        std::lock_guard l(s.m);
        if (!s.running) return;
        s.stopping = true;
        s.running = false;
    }
    auto until = std::chrono::steady_clock::now() + timeout;
    while (s.q.size() && std::chrono::steady_clock::now() < until)
        std::this_thread::yield();
    if (s.q.size()) {
        detail::LogItem x;
        while (s.q.try_pop(x))
            s.at.shutdown_abandoned++;
    }
    {
        std::lock_guard l(s.m);
        s.q.notify();
    }
    if (s.worker.joinable()) s.worker.join();
}

Stats stats()
{
    auto& s = detail::state();
    Stats out;
    out.accepted = s.at.accepted.load();
    out.queue_dropped = s.at.queue_dropped.load();
    out.shutdown_abandoned = s.at.shutdown_abandoned.load();
    out.format_failed = s.at.format_failed.load();
    out.oversize_truncated = s.at.oversize_truncated.load();
    out.metadata_truncated = s.at.metadata_truncated.load();
    out.sink_filtered = s.at.sink_filtered.load();
    out.sink_failed = s.at.sink_failed.load();
    out.pre_init = s.at.pre_init.load();
    out.post_shutdown = s.at.post_shutdown.load();
    out.flushes = s.at.flushes.load();
    for (std::size_t i = 0; i < s.sinks.size(); ++i)
        out.persisted[s.sinks[i]->name()] = s.persisted[i].load();
    return out;
}
}  // namespace flux
