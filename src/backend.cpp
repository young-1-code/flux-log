#include <atomic>
#include <cstddef>
#include <mutex>
#include <string>
#include <string_view>
#include <utility>
#include <vector>
#include "detail/state.hpp"

namespace flux::detail {
// 后端循环：阻塞取一条，向每个满足等级阈值的 sink 写入，再按需 flush。
void backend_loop()
{
    auto& s = state();
    constexpr std::size_t batch_capacity = 256;
    std::vector<LogItem> batch;
    std::vector<std::string> lines;
    std::vector<std::string_view> views;
    batch.reserve(batch_capacity);
    lines.resize(batch_capacity);
    views.reserve(batch_capacity);
    for (;;) {
        LogItem first;
        if (!s.q.wait_pop(first, s.cfg.flush_interval)) {
            std::lock_guard l(s.m);
            if (s.stopping && s.q.size() == 0) break;
            continue;
        }
        batch.clear();
        batch.push_back(std::move(first));
        while (batch.size() < batch_capacity) {
            LogItem item;
            if (!s.q.try_pop(item)) break;
            batch.push_back(std::move(item));
        }
        for (std::size_t i = 0; i < batch.size(); ++i) {
            // 保留 string 的内部容量，只清除上一批的内容。
            lines[i].clear();
            s.fmt->format(batch[i], lines[i]);
        }
        bool flush_needed = false;
        for (const auto& item : batch)
            if (item.level >= flux::Level::Error) flush_needed = true;
        for (std::size_t si = 0; si < s.sinks.size(); ++si) {
            auto& k = s.sinks[si];
            views.clear();
            std::size_t filtered = 0;
            const auto sink_level = static_cast<unsigned>(k->level());
            for (std::size_t i = 0; i < batch.size(); ++i) {
                if (static_cast<unsigned>(batch[i].level) < sink_level) {
                    ++filtered;
                } else {
                    views.emplace_back(lines[i]);
                }
            }
            if (filtered > 0) s.at.sink_filtered.fetch_add(filtered, std::memory_order_relaxed);
            if (views.empty()) continue;
            if (k->write(views)) {
                s.persisted[si].fetch_add(views.size(), std::memory_order_relaxed);
            } else {
                s.at.sink_failed.fetch_add(views.size(), std::memory_order_relaxed);
            }
            if (flush_needed && k->flush()) s.at.flushes.fetch_add(1, std::memory_order_relaxed);
        }
    }
    // 退出时最后一次 flush，正常批次只在周期或 error/panic 时 flush。
    for (auto& k : s.sinks)
        k->flush();
}
}  // namespace flux::detail
