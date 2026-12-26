#include <algorithm>
#include <cctype>
#include <chrono>
#include <ctime>
#include <filesystem>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>
#include "sink.hpp"

namespace {
bool is_date_yyyy_mm_dd(std::string_view s) noexcept
{
    if (s.size() != 10) return false;
    auto digit = [&](std::size_t i) { return std::isdigit(static_cast<unsigned char>(s[i])) != 0; };
    return digit(0) && digit(1) && digit(2) && digit(3) && s[4] == '-' && digit(5) && digit(6) && s[7] == '-' &&
           digit(8) && digit(9);
}

class DailySink final : public flux::Sink {
    std::string base_;
    unsigned keep_;
    flux::DailyClock clock_;
    std::string day_;
    mutable std::mutex name_mutex_;
    std::string current_name_;
    std::shared_ptr<flux::Sink> current_;

    std::string path_for(std::string_view d) const
    {
        auto p = base_.find("{d}");
        if (p != std::string::npos) {
            auto x = base_;
            x.replace(p, 3, d);
            return x;
        }
        const auto slash = base_.find_last_of("/\\");
        const auto dot = base_.find_last_of('.');
        if (dot == std::string::npos || (slash != std::string::npos && dot < slash)) {
            std::string out = base_;
            out.push_back('.');
            out.append(d);
            return out;
        }
        std::string out = base_.substr(0, dot);
        out.push_back('.');
        out.append(d);
        out.append(base_.substr(dot));
        return out;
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

    void sync_fsync_policy() noexcept
    {
        const auto policy = fsync_policy();
        if (current_ && current_->fsync_policy() != policy) current_->set_fsync(policy);
    }

    void cleanup_old_files() const noexcept
    {
        if (keep_ == 0) return;
        try {
            constexpr std::string_view marker = "__FLUX_DATE__";
            const auto pattern_path = std::filesystem::path(path_for(marker));
            const auto dir = pattern_path.has_parent_path() ? pattern_path.parent_path() : std::filesystem::path(".");
            const auto fname_pattern = pattern_path.filename().string();
            const auto pos = fname_pattern.find(marker);
            if (pos == std::string::npos) return;
            const auto prefix = std::string_view(fname_pattern).substr(0, pos);
            const auto suffix = std::string_view(fname_pattern).substr(pos + marker.size());

            std::error_code ec;
            std::vector<std::pair<std::string, std::filesystem::path>> old_files;
            for (const auto& entry : std::filesystem::directory_iterator(dir, ec)) {
                if (ec) break;
                if (!entry.is_regular_file(ec)) continue;
                const auto name = entry.path().filename().string();
                if (name.size() != prefix.size() + 10 + suffix.size()) continue;
                if (!std::string_view(name).starts_with(prefix) || !std::string_view(name).ends_with(suffix)) continue;
                const auto date = std::string_view(name).substr(prefix.size(), 10);
                if (!is_date_yyyy_mm_dd(date) || date == day_) continue;
                old_files.emplace_back(std::string(date), entry.path());
            }
            if (old_files.size() <= keep_) return;
            std::sort(old_files.begin(), old_files.end(),
                      [](const auto& a, const auto& b) { return a.first < b.first; });
            const std::size_t to_remove = old_files.size() - keep_;
            for (std::size_t i = 0; i < to_remove; ++i) {
                std::filesystem::remove(old_files[i].second, ec);
            }
        } catch (...) {
        }
    }

 public:
    DailySink(std::string p, unsigned k, flux::DailyClock c)
        : base_(std::move(p)),
          keep_(k),
          clock_(c ? std::move(c) : flux::DailyClock([] { return std::chrono::system_clock::now(); }))
    {
        day_ = today();
        current_name_ = path_for(day_);
        current_ = flux::make_file_sink(current_name_, std::nullopt, 1 << 20);
        current_->set_fsync(fsync_policy());
        cleanup_old_files();
    }

    bool write(std::span<const std::string_view> ls) noexcept override
    {
        try {
            sync_fsync_policy();
            auto d = today();
            if (d != day_) {
                const auto policy = fsync_policy();
                if (policy == flux::FsyncPolicy::OnRotation) {
                    current_->set_fsync(flux::FsyncPolicy::Always);
                }
                (void)current_->flush();
                auto next_path = path_for(d);
                auto next_sink = flux::make_file_sink(next_path, std::nullopt, 1 << 20);
                next_sink->set_fsync(policy);
                current_ = std::move(next_sink);
                day_ = std::move(d);
                {
                    std::lock_guard lock(name_mutex_);
                    current_name_ = std::move(next_path);
                }
                cleanup_old_files();
            }
            return current_->write(ls);
        } catch (...) {
            return false;
        }
    }

    bool flush() noexcept override
    {
        sync_fsync_policy();
        return current_->flush();
    }

    std::string name() const override
    {
        std::lock_guard lock(name_mutex_);
        return current_name_;
    }
};
}  // namespace

namespace flux {
std::shared_ptr<Sink> make_daily_file_sink(std::string p, unsigned keep, DailyClock c)
{
    return std::make_shared<DailySink>(std::move(p), keep, std::move(c));
}
}  // namespace flux
