#include <algorithm>
#include <charconv>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <ctime>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>
#include "detail/log_item.hpp"
#include "detail/state.hpp"
#include "detail/symbol_table.hpp"
#include "formatter.hpp"
#include "level.hpp"

namespace {
using flux::detail::LogItem;
using flux::detail::SymbolTable;

void append_uint(std::string& out, std::uint64_t value)
{
    char buffer[32];
    auto [end, error] = std::to_chars(buffer, buffer + sizeof(buffer), value);
    if (error == std::errc{}) out.append(buffer, end);
}

// 缓存整秒前缀 "YYYY-MM-DD HH:MM:SS"，同一秒内避免重复调用 localtime_r 与 strftime。
class TimestampCache {
    std::time_t last_sec_{-1};
    char sec_buf_[32]{};
    std::size_t sec_len_{0};

 public:
    void append(std::string& out, std::uint64_t ns)
    {
        const auto sec = static_cast<std::time_t>(ns / 1000000000ULL);
        if (sec != last_sec_) [[unlikely]] {
            std::tm tm{};
            localtime_r(&sec, &tm);
            sec_len_ = std::strftime(sec_buf_, sizeof(sec_buf_), "%Y-%m-%d %H:%M:%S", &tm);
            last_sec_ = sec;
        }
        const auto micros = static_cast<std::uint32_t>((ns / 1000ULL) % 1000000ULL);
        char suffix[7];
        suffix[0] = '.';
        std::uint32_t v = micros;
        suffix[6] = static_cast<char>('0' + (v % 10));
        v /= 10;
        suffix[5] = static_cast<char>('0' + (v % 10));
        v /= 10;
        suffix[4] = static_cast<char>('0' + (v % 10));
        v /= 10;
        suffix[3] = static_cast<char>('0' + (v % 10));
        v /= 10;
        suffix[2] = static_cast<char>('0' + (v % 10));
        v /= 10;
        suffix[1] = static_cast<char>('0' + (v % 10));
        if (sec_len_ == 19) [[likely]] {
            char buf[26];
            std::memcpy(buf, sec_buf_, 19);
            std::memcpy(buf + 19, suffix, 7);
            out.append(buf, sizeof(buf));
        } else {
            out.append(sec_buf_, sec_len_);
            out.append(suffix, sizeof(suffix));
        }
    }
};

// PatternFormatter 把生产时间戳和符号表字段渲染成最终文本行。
class PatternFormatter final : public flux::Formatter {
    enum class Kind { Literal, Timestamp, Level, Tid, Name, File, Line, Message };
    struct Token {
        Kind kind;
        std::string literal;
    };
    std::vector<Token> tokens_;
    SymbolTable* names_;
    SymbolTable* files_;
    TimestampCache ts_cache_;

 public:
    PatternFormatter(std::string p, SymbolTable* names, SymbolTable* files) : names_(names), files_(files)
    {
        std::size_t pos = 0;
        while (pos < p.size()) {
            auto open = p.find('{', pos);
            if (open != pos)
                tokens_.push_back(
                    {Kind::Literal, p.substr(pos, open == std::string::npos ? p.size() - pos : open - pos)});
            if (open == std::string::npos) break;
            auto close = p.find('}', open + 1);
            if (close == std::string::npos) throw std::invalid_argument("unterminated pattern token");
            auto key = std::string_view(p).substr(open + 1, close - open - 1);
            Kind kind;
            if (key == "ts")
                kind = Kind::Timestamp;
            else if (key == "level")
                kind = Kind::Level;
            else if (key == "tid")
                kind = Kind::Tid;
            else if (key == "name")
                kind = Kind::Name;
            else if (key == "file")
                kind = Kind::File;
            else if (key == "line")
                kind = Kind::Line;
            else if (key == "msg")
                kind = Kind::Message;
            else
                throw std::invalid_argument("unknown pattern token: " + std::string(key));
            tokens_.push_back({kind, {}});
            pos = close + 1;
        }
    }

    void format(const LogItem& i, std::string& o) noexcept override
    {
        try {
            for (const auto& token : tokens_) {
                switch (token.kind) {
                    case Kind::Literal:
                        o.append(token.literal);
                        break;
                    case Kind::Timestamp:
                        ts_cache_.append(o, i.ns);
                        break;
                    case Kind::Level:
                        o.append(flux::level_str(i.level));
                        break;
                    case Kind::Tid:
                        append_uint(o, i.tid);
                        break;
                    case Kind::Name:
                        if (names_) o.append(names_->resolve(i.name_id));
                        break;
                    case Kind::File:
                        if (files_) o.append(files_->resolve(i.file_id));
                        break;
                    case Kind::Line:
                        append_uint(o, i.line);
                        break;
                    case Kind::Message:
                        o.append(i.view());
                        break;
                }
            }
            o.push_back('\n');
        } catch (...) {
        }
    }
};

// 默认 pattern 的专用快速路径：字段顺序固定，不再解释 token。
class FastDefaultFormatter final : public flux::Formatter {
    SymbolTable* names_;
    SymbolTable* files_;
    TimestampCache ts_cache_;

 public:
    FastDefaultFormatter(SymbolTable* names, SymbolTable* files) : names_(names), files_(files) {}

    void format(const LogItem& item, std::string& out) noexcept override
    {
        try {
            const std::size_t needed = out.size() + 64 + item.text_len;
            if (needed > out.capacity()) [[unlikely]] {
                out.reserve(std::max(needed, out.capacity() * 2));
            }
            ts_cache_.append(out, item.ns);
            out.append(" [");
            out.append(flux::level_str(item.level));
            out.append("][");
            append_uint(out, item.tid);
            out.append("][");
            out.append(names_->resolve(item.name_id));
            out.append("][");
            out.append(files_->resolve(item.file_id));
            out.push_back(':');
            append_uint(out, item.line);
            out.push_back(']');
            out.append(item.view());
            out.push_back('\n');
        } catch (...) {
        }
    }
};
}  // namespace

namespace flux {
std::unique_ptr<Formatter> make_pattern_formatter(std::string_view p, detail::SymbolTable* names,
                                                  detail::SymbolTable* files)
{
    return std::make_unique<PatternFormatter>(
        p.empty() ? "{ts} [{level}][{tid}][{name}][{file}:{line}]{msg}" : std::string(p), names, files);
}

namespace detail {
std::unique_ptr<flux::Formatter> make_fast_default_formatter(SymbolTable* names, SymbolTable* files)
{
    return std::make_unique<FastDefaultFormatter>(names, files);
}
}  // namespace detail
}  // namespace flux
