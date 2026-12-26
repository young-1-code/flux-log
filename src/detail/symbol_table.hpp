#pragma once
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace flux::detail {
// 符号表只在注册阶段加写锁；运行阶段通过稳定指针原子读取。
class SymbolTable {
    static constexpr std::size_t max_symbols = 65536;
    std::unique_ptr<std::atomic<const std::string*>[]> slots_;
    std::vector<std::unique_ptr<std::string>> storage_;
    std::unordered_map<std::string, std::uint16_t> ids_;
    std::mutex write_mutex_;

 public:
    SymbolTable() : slots_(std::make_unique<std::atomic<const std::string*>[]>(max_symbols))
    {
        for (std::size_t i = 0; i < max_symbols; ++i)
            slots_[i].store(nullptr, std::memory_order_relaxed);
    }

    std::uint16_t intern(std::string_view value) noexcept
    {
        try {
            std::lock_guard lock(write_mutex_);
            auto it = ids_.find(std::string(value));
            if (it != ids_.end()) return it->second;
            if (storage_.size() + 1 >= max_symbols) return 0;
            auto text = std::make_unique<std::string>(value);
            const auto id = static_cast<std::uint16_t>(storage_.size() + 1);
            const auto* stable = text.get();
            storage_.push_back(std::move(text));
            ids_.emplace(*stable, id);
            slots_[id].store(stable, std::memory_order_release);
            return id;
        } catch (...) {
            return 0;
        }
    }

    std::string_view resolve(std::uint16_t id) const noexcept
    {
        if (id == 0) return {};
        const auto* value = slots_[id].load(std::memory_order_acquire);
        return value ? std::string_view(*value) : std::string_view{};
    }
};
}  // namespace flux::detail
