#pragma once
#include <cstdint>
#include <memory>
#include <string_view>
#include "level.hpp"

namespace flux::detail {
// 队列元素固定为 288B；spill 只在消息超过 256B 时分配。
struct LogItem {
    std::uint64_t ns{};
    std::uint32_t tid{};
    std::uint16_t text_len{};
    Level level{Level::Info};
    std::uint16_t name_id{};
    std::uint16_t file_id{};
    std::uint32_t line{};
    char text[256]{};
    std::unique_ptr<char[]> spill;

    std::string_view view() const noexcept
    {
        return spill ? std::string_view(spill.get(), text_len) : std::string_view(text, text_len);
    }
};
static_assert(sizeof(LogItem) == 288, "LogItem ABI must remain 288 bytes");
}  // namespace flux::detail
