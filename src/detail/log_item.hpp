#pragma once
#include <cstdint>
#include <cstring>
#include <memory>
#include <string_view>
#include <utility>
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
    char text[256];
    std::unique_ptr<char[]> spill;

    LogItem() noexcept = default;
    LogItem(const LogItem&) = delete;
    LogItem& operator=(const LogItem&) = delete;

    LogItem(LogItem&& other) noexcept
        : ns(other.ns),
          tid(other.tid),
          text_len(other.text_len),
          level(other.level),
          name_id(other.name_id),
          file_id(other.file_id),
          line(other.line),
          spill(std::move(other.spill))
    {
        if (!spill && text_len > 0) std::memcpy(text, other.text, text_len);
    }

    LogItem& operator=(LogItem&& other) noexcept
    {
        if (this != &other) {
            ns = other.ns;
            tid = other.tid;
            text_len = other.text_len;
            level = other.level;
            name_id = other.name_id;
            file_id = other.file_id;
            line = other.line;
            spill = std::move(other.spill);
            if (!spill && text_len > 0) std::memcpy(text, other.text, text_len);
        }
        return *this;
    }

    std::string_view view() const noexcept
    {
        return spill ? std::string_view(spill.get(), text_len) : std::string_view(text, text_len);
    }
};
static_assert(sizeof(LogItem) == 288, "LogItem ABI must remain 288 bytes");
}  // namespace flux::detail
