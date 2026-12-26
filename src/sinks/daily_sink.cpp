#include <chrono>
#include <ctime>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include "sink.hpp"

namespace {
class DailySink final : public flux::Sink {
    std::string base_;
    [[maybe_unused]] unsigned keep_;
    flux::DailyClock clock_;
    std::string day_;
    std::shared_ptr<flux::Sink> current_;

    std::string path_for(const std::string& d) const
    {
        auto p = base_.find("{d}");
        if (p != std::string::npos) {
            auto x = base_;
            x.replace(p, 3, d);
            return x;
        }
        auto dot = base_.find_last_of('.');
        return dot == std::string::npos ? base_ + "." + d : base_.substr(0, dot) + "." + d + base_.substr(dot);
    }

    std::string today() const
    {
        auto t = std::chrono::system_clock::to_time_t(clock_());
        std::tm tm{};
        localtime_r(&t, &tm);
        char b[16];
        std::strftime(b, sizeof b, "%Y-%m-%d", &tm);
        return b;
    }

 public:
    DailySink(std::string p, unsigned k, flux::DailyClock c)
        : base_(std::move(p)),
          keep_(k),
          clock_(c ? std::move(c) : flux::DailyClock([] { return std::chrono::system_clock::now(); }))
    {
        day_ = today();
        current_ = flux::make_file_sink(path_for(day_), std::nullopt, 1 << 20);
    }

    bool write(std::span<const std::string_view> ls) noexcept override
    {
        try {
            auto d = today();
            if (d != day_) {
                current_->flush();
                day_ = d;
                current_ = flux::make_file_sink(path_for(day_), std::nullopt, 1 << 20);
            }
            return current_->write(ls);
        } catch (...) {
            return false;
        }
    }

    bool flush() noexcept override { return current_->flush(); }
    std::string name() const override { return path_for(day_); }
};
}  // namespace

namespace flux {
std::shared_ptr<Sink> make_daily_file_sink(std::string p, unsigned keep, DailyClock c)
{
    return std::make_shared<DailySink>(std::move(p), keep, std::move(c));
}
}  // namespace flux
