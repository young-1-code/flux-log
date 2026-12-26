#pragma once
#include <atomic>
#include <cstddef>
#include <format>
#include <source_location>
#include <string>
#include <string_view>
#include <utility>
#include "config.hpp"
#include "level.hpp"
namespace flux {
class Logger;
namespace detail {
void emit(Logger&, Level, std::source_location, std::string_view, bool truncated = false) noexcept;
void record_format_failed() noexcept;

struct BoundedCharIter {
    char* cur;
    char* end;
    using difference_type = std::ptrdiff_t;
    BoundedCharIter& operator*() noexcept { return *this; }
    BoundedCharIter& operator++() noexcept { return *this; }
    BoundedCharIter operator++(int) noexcept { return *this; }
    BoundedCharIter& operator=(char c) noexcept
    {
        if (cur < end) *cur++ = c;
        return *this;
    }
};
}  // namespace detail
class Logger {
 public:
    // 热路径只做等级判断；默认阈值为 Info。
    bool should_log(Level l) const noexcept
    {
        return static_cast<unsigned>(l) >= static_cast<unsigned>(level_.load(std::memory_order_relaxed));
    }
    void set_level(Level l) noexcept { level_.store(l, std::memory_order_relaxed); }
    Level level() const noexcept { return level_.load(std::memory_order_relaxed); }
    void set_overflow(OverflowPolicy p) noexcept { policy_.store(p, std::memory_order_relaxed); }
    OverflowPolicy overflow() const noexcept { return policy_.load(std::memory_order_relaxed); }
    // 参数在生产线程展开，常规消息（<=256B）直接在栈上格式化，零堆分配。
    template <class... A>
    void log(Level l, std::source_location loc, std::format_string<A...> fmt, A&&... a) noexcept
    {
        try {
            char buf[256];
            const auto res = std::format_to_n(buf, sizeof(buf), fmt, std::forward<A>(a)...);
            const auto total = static_cast<std::size_t>(res.size);
            if (total <= sizeof(buf)) [[likely]] {
                detail::emit(*this, l, loc, std::string_view(buf, total), false);
                return;
            }
            const bool truncated = total > 65535;
            const std::size_t capped = truncated ? 65535 : total;
            std::string overflow(capped, '\0');
            std::vformat_to(detail::BoundedCharIter{overflow.data(), overflow.data() + capped}, fmt.get(),
                            std::make_format_args(a...));
            detail::emit(*this, l, loc, overflow, truncated);
        } catch (...) {
            detail::record_format_failed();
        }
    }

 private:
    friend Logger& get(std::string_view);
    friend void init(Config);
    friend void shutdown(std::chrono::milliseconds);
    std::string name_;
    std::uint16_t name_id_{0};
    std::atomic<Level> level_{Level::Info};
    std::atomic<OverflowPolicy> policy_{OverflowPolicy::DropNewest};
    friend void detail::emit(Logger&, Level, std::source_location, std::string_view, bool) noexcept;
};
}  // namespace flux
