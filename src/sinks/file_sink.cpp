#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#include <cerrno>
#include <cstddef>
#include <filesystem>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include "sink.hpp"

namespace {
// 文件 sink 只由后端线程访问，内部缓冲减少 write 次数。
class FileSink final : public flux::Sink {
 protected:
    std::string path_;
    int fd_{-1};
    std::string buf_;
    std::size_t limit_;
    std::size_t written_{0};
    std::optional<flux::Rotate> rot_;

 public:
    FileSink(std::string p, std::size_t b, std::optional<flux::Rotate> r) : path_(std::move(p)), limit_(b), rot_(r)
    {
        fd_ = ::open(path_.c_str(), O_WRONLY | O_CREAT | O_APPEND, 0644);
        if (fd_ < 0) throw std::system_error(errno, std::generic_category(), "open log");
        struct stat st {};
        if (::fstat(fd_, &st) == 0) written_ = static_cast<std::size_t>(st.st_size);
    }

    ~FileSink() override
    {
        flush();
        if (fd_ >= 0) ::close(fd_);
    }

    bool write(std::span<const std::string_view> ls) noexcept override
    {
        try {
            if (fd_ < 0) {
                fd_ = ::open(path_.c_str(), O_WRONLY | O_CREAT | O_APPEND, 0644);
                if (fd_ < 0) return false;
                struct stat st {};
                written_ = (::fstat(fd_, &st) == 0) ? static_cast<std::size_t>(st.st_size) : 0;
            }
            std::size_t n = 0;
            for (auto s : ls)
                n += s.size();
            if (rot_ && rot_->max_size && (written_ + buf_.size() > 0) && (written_ + buf_.size() + n > rot_->max_size)) {
                if (!flush()) return false;
                if (fsync_policy() == flux::FsyncPolicy::OnRotation) {
                    (void)::fsync(fd_);
                }
                ::close(fd_);
                fd_ = -1;
                std::error_code ec;
                if (rot_->keep == 0) {
                    std::filesystem::remove(path_, ec);
                } else {
                    for (unsigned i = rot_->keep; i > 0; --i) {
                        auto a = path_ + "." + std::to_string(i);
                        if (i == rot_->keep) {
                            std::filesystem::remove(a, ec);
                        } else if (std::filesystem::exists(a, ec)) {
                            auto b = path_ + "." + std::to_string(i + 1);
                            std::filesystem::rename(a, b, ec);
                        }
                    }
                    if (std::filesystem::exists(path_, ec)) std::filesystem::rename(path_, path_ + ".1", ec);
                }
                fd_ = ::open(path_.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
                if (fd_ < 0) return false;
                written_ = 0;
            }
            for (auto s : ls)
                buf_.append(s);
            if (buf_.size() >= limit_) return flush();
            return true;
        } catch (...) {
            return false;
        }
    }

    bool flush() noexcept override
    {
        try {
            if (fd_ < 0) return false;
            std::size_t offset = 0;
            while (offset < buf_.size()) {
                const auto n = ::write(fd_, buf_.data() + offset, buf_.size() - offset);
                if (n < 0 && errno == EINTR) continue;
                if (n <= 0) {
                    if (offset > 0) {
                        buf_.erase(0, offset);
                        written_ += offset;
                    }
                    return false;
                }
                offset += static_cast<std::size_t>(n);
            }
            written_ += offset;
            buf_.clear();
            if (fsync_policy() == flux::FsyncPolicy::Always && ::fsync(fd_) != 0) return false;
            return true;
        } catch (...) {
            return false;
        }
    }

    std::string name() const override { return path_; }
};
}  // namespace

namespace flux {
std::shared_ptr<Sink> make_file_sink(std::string p, std::optional<Rotate> r, std::size_t b)
{
    return std::make_shared<FileSink>(std::move(p), b, r);
}

std::shared_ptr<Sink> make_rotating_file_sink(std::string p, Rotate r, std::size_t b)
{
    return make_file_sink(std::move(p), r, b);
}
}  // namespace flux
