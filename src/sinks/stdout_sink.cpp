#include <cstdio>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include "sink.hpp"

namespace {
class StdoutSink final : public flux::Sink {
    std::FILE* f_;

 public:
    explicit StdoutSink(std::FILE* f) : f_(f) {}

    bool write(std::span<const std::string_view> ls) noexcept override
    {
        for (auto s : ls)
            if (std::fwrite(s.data(), 1, s.size(), f_) != s.size()) return false;
        return true;
    }

    bool flush() noexcept override { return std::fflush(f_) == 0; }
    std::string name() const override { return "stdout"; }
};
}  // namespace

namespace flux {
std::shared_ptr<Sink> make_stdout_sink(std::FILE* f)
{
    return std::make_shared<StdoutSink>(f);
}
}  // namespace flux
