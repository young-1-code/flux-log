#include <charconv>
#include <chrono>
#include <cstdint>
#include <ctime>
#include <iomanip>
#include <memory>
#include <sstream>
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

std::chrono::system_clock::time_point time_point_from_ns(std::uint64_t ns)
{
    const auto duration = std::chrono::duration_cast<std::chrono::system_clock::duration>(
        std::chrono::nanoseconds(ns));
    return std::chrono::system_clock::time_point(duration);
}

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
            std::string timestamp;
            for (const auto& token : tokens_) {
                switch (token.kind) {
                    case Kind::Literal:
                        o += token.literal;
                        break;
                    case Kind::Timestamp:
                        if (timestamp.empty()) {
                            std::ostringstream ts;
                            auto tp = time_point_from_ns(i.ns);
                            auto t = std::chrono::system_clock::to_time_t(tp);
                            std::tm tm{};
                            localtime_r(&t, &tm);
                            const auto micros =
                                std::chrono::duration_cast<std::chrono::microseconds>(tp.time_since_epoch()) % 1000000;
                            ts << std::put_time(&tm, "%Y-%m-%d %H:%M:%S") << '.' << std::setfill('0') << std::setw(6)
                               << micros.count();
                            timestamp = ts.str();
                        }
                        o += timestamp;
                        break;
                    case Kind::Level:
                        o += flux::level_str(i.level);
                        break;
                    case Kind::Tid:
                        o += std::to_string(i.tid);
                        break;
                    case Kind::Name:
                        if (names_) o += names_->resolve(i.name_id);
                        break;
                    case Kind::File:
                        if (files_) o += files_->resolve(i.file_id);
                        break;
                    case Kind::Line:
                        o += std::to_string(i.line);
                        break;
                    case Kind::Message:
                        o += i.view();
                        break;
                }
            }
            o += '\n';
        } catch (...) {
        }
    }
};

// 默认 pattern 的专用快速路径：字段顺序固定，不再解释 token。
class FastDefaultFormatter final : public flux::Formatter {
    SymbolTable* names_;
    SymbolTable* files_;

    static void append_uint(std::string& out, std::uint64_t value)
    {
        char buffer[32];
        auto [end, error] = std::to_chars(buffer, buffer + sizeof(buffer), value);
        if (error == std::errc{}) out.append(buffer, end);
    }

    static void append_timestamp(std::string& out, std::uint64_t ns)
    {
        const auto tp = time_point_from_ns(ns);
        const auto seconds = std::chrono::system_clock::to_time_t(tp);
        std::tm tm{};
        localtime_r(&seconds, &tm);
        char date[32];
        const auto length = std::strftime(date, sizeof(date), "%Y-%m-%d %H:%M:%S", &tm);
        out.append(date, length);
        out.push_back('.');
        const auto micros = std::chrono::duration_cast<std::chrono::microseconds>(tp.time_since_epoch()) % 1000000;
        char digits[16];
        auto [end, error] = std::to_chars(digits, digits + sizeof(digits), micros.count());
        if (error == std::errc{}) {
            const auto count = static_cast<std::size_t>(end - digits);
            out.append(6 - count, '0');
            out.append(digits, end);
        }
    }

 public:
    FastDefaultFormatter(SymbolTable* names, SymbolTable* files) : names_(names), files_(files) {}

    void format(const LogItem& item, std::string& out) noexcept override
    {
        try {
            out.reserve(out.size() + 64 + item.text_len);
            append_timestamp(out, item.ns);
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
            out.append("]");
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
