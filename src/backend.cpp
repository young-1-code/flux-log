#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <mutex>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>
#include "detail/state.hpp"

namespace flux::detail {
// 后端循环：批量消费队列，向每个满足等级阈值的 sink 写入，并统一处理定时/显式/错误刷盘与退出排空。
void backend_loop()
{
    auto& s = state();
    constexpr std::size_t batch_capacity = 256;
    std::vector<LogItem> batch;
    std::string batch_buf;
    std::array<std::size_t, batch_capacity + 1> offsets{};
    std::vector<std::string_view> views;
    batch.reserve(batch_capacity);
    batch_buf.reserve(batch_capacity * 128);
    views.reserve(batch_capacity);

    auto flush_all_sinks = [&]() {
        for (auto& k : s.sinks) {
            if (k->flush()) s.at.flushes.fetch_add(1, std::memory_order_relaxed);
        }
    };

    auto complete_flush_requests = [&](std::uint64_t completed_seq) {
        {
            std::lock_guard lock(s.flush_mutex);
            if (completed_seq > s.flush_completed) s.flush_completed = completed_seq;
        }
        s.flush_cv.notify_all();
    };

    auto drain_abandoned = [&]() {
        LogItem dropped;
        std::uint64_t abandoned = 0;
        while (s.q.try_pop(dropped))
            ++abandoned;
        if (abandoned > 0) s.at.shutdown_abandoned.fetch_add(abandoned, std::memory_order_relaxed);
    };

    auto last_flush_time = std::chrono::steady_clock::now();
    bool has_unflushed = false;
    std::uint64_t last_flush_seq = 0;
    std::uint64_t pending_flush_target = 0;
    std::size_t drained_for_flush = 0;

    for (;;) {
        if (s.abandon_queue.load(std::memory_order_acquire)) {
            drain_abandoned();
            break;
        }

        std::chrono::milliseconds wait_ms = s.cfg.flush_interval;
        if (has_unflushed) {
            const auto elapsed = std::chrono::steady_clock::now() - last_flush_time;
            if (elapsed >= s.cfg.flush_interval) {
                wait_ms = std::chrono::milliseconds(0);
            } else {
                wait_ms = std::chrono::duration_cast<std::chrono::milliseconds>(s.cfg.flush_interval - elapsed);
                if (wait_ms.count() == 0) wait_ms = std::chrono::milliseconds(1);
            }
        } else if (wait_ms.count() <= 0) {
            wait_ms = std::chrono::milliseconds(10);
        }

        LogItem first;
        bool got_item = (wait_ms.count() == 0) ? s.q.try_pop(first) : s.q.wait_pop(first, wait_ms);

        if (!got_item) {
            if (s.abandon_queue.load(std::memory_order_acquire)) {
                drain_abandoned();
                break;
            }
            const auto queue_size = s.q.size();
            const auto req_seq = s.flush_requested.load(std::memory_order_acquire);
            if (req_seq > last_flush_seq && queue_size == 0) {
                flush_all_sinks();
                has_unflushed = false;
                last_flush_time = std::chrono::steady_clock::now();
                last_flush_seq = req_seq;
                pending_flush_target = 0;
                drained_for_flush = 0;
                complete_flush_requests(req_seq);
            } else if (has_unflushed) {
                const auto now = std::chrono::steady_clock::now();
                if (now - last_flush_time >= s.cfg.flush_interval) {
                    flush_all_sinks();
                    has_unflushed = false;
                    last_flush_time = now;
                }
            }
            if (s.stopping.load(std::memory_order_acquire) && s.producers_drained.load(std::memory_order_acquire)) {
                if (!s.q.try_pop(first)) break;
                got_item = true;
            } else {
                if (queue_size != 0) std::this_thread::yield();
                continue;
            }
        }

        const auto req_seq = s.flush_requested.load(std::memory_order_acquire);
        if (req_seq > last_flush_seq && pending_flush_target == 0) {
            pending_flush_target = req_seq;
            drained_for_flush = 0;
        }

        batch.clear();
        batch.push_back(std::move(first));
        while (batch.size() < batch_capacity) {
            LogItem item;
            if (!s.q.try_pop(item)) break;
            batch.push_back(std::move(item));
        }

        batch_buf.clear();
        offsets[0] = 0;
        bool batch_has_error = false;
        for (std::size_t i = 0; i < batch.size(); ++i) {
            s.fmt->format(batch[i], batch_buf);
            offsets[i + 1] = batch_buf.size();
            if (batch[i].level >= flux::Level::Error) batch_has_error = true;
        }

        for (std::size_t si = 0; si < s.sinks.size(); ++si) {
            auto& k = s.sinks[si];
            views.clear();
            std::size_t accepted_count = 0;
            std::size_t filtered = 0;
            const auto sink_level = static_cast<unsigned>(k->level());
            if (sink_level == 0) [[likely]] {
                accepted_count = batch.size();
                if (!batch_buf.empty()) views.emplace_back(batch_buf);
            } else {
                std::size_t run_start = 0;
                bool in_run = false;
                for (std::size_t i = 0; i < batch.size(); ++i) {
                    if (static_cast<unsigned>(batch[i].level) < sink_level) {
                        ++filtered;
                        if (in_run) {
                            if (offsets[i] > run_start)
                                views.emplace_back(batch_buf.data() + run_start, offsets[i] - run_start);
                            in_run = false;
                        }
                    } else {
                        ++accepted_count;
                        if (!in_run) {
                            run_start = offsets[i];
                            in_run = true;
                        }
                    }
                }
                if (in_run && offsets[batch.size()] > run_start) {
                    views.emplace_back(batch_buf.data() + run_start, offsets[batch.size()] - run_start);
                }
            }
            if (filtered > 0) s.at.sink_filtered.fetch_add(filtered, std::memory_order_relaxed);
            if (accepted_count == 0) continue;
            if (k->write(views)) {
                s.persisted[si].fetch_add(accepted_count, std::memory_order_relaxed);
                has_unflushed = true;
            } else {
                s.at.sink_failed.fetch_add(accepted_count, std::memory_order_relaxed);
            }
        }

        bool fulfill_flush = false;
        if (pending_flush_target > last_flush_seq) {
            drained_for_flush += batch.size();
            if (s.q.size() == 0 || drained_for_flush >= s.q.capacity()) {
                fulfill_flush = true;
            }
        }

        const auto now = std::chrono::steady_clock::now();
        const bool interval_elapsed =
            has_unflushed && (s.cfg.flush_interval.count() == 0 || (now - last_flush_time) >= s.cfg.flush_interval);

        if (batch_has_error || fulfill_flush || interval_elapsed) {
            flush_all_sinks();
            has_unflushed = false;
            last_flush_time = now;
            if (fulfill_flush) {
                last_flush_seq = pending_flush_target;
                pending_flush_target = 0;
                drained_for_flush = 0;
                complete_flush_requests(last_flush_seq);
            }
        }
    }

    // 退出时最后一次 flush，并通知所有等待中的 flush/shutdown 调用方。
    flush_all_sinks();
    {
        std::lock_guard lock(s.flush_mutex);
        s.backend_stopped = true;
        const auto req = s.flush_requested.load(std::memory_order_acquire);
        if (req > s.flush_completed) s.flush_completed = req;
    }
    s.flush_cv.notify_all();
}
}  // namespace flux::detail
