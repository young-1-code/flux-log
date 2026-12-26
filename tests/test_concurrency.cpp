#include <unistd.h>
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <memory>
#include <mutex>
#include <span>
#include <string>
#include <string_view>
#include <thread>
#include <vector>
#include <log.hpp>

namespace {
#define FLUX_CHECK(cond)                                                                                \
    do {                                                                                                \
        if (!(cond)) {                                                                                  \
            std::cerr << "CHECK FAILED at " << __FILE__ << ":" << __LINE__ << ": " #cond << '\n';       \
            std::exit(1);                                                                               \
        }                                                                                               \
    } while (0)

std::filesystem::path make_temp_dir(std::string_view tag)
{
    auto dir = std::filesystem::temp_directory_path() /
               ("flux-test-conc-" + std::string(tag) + "-" + std::to_string(::getpid()));
    std::filesystem::remove_all(dir);
    std::filesystem::create_directories(dir);
    return dir;
}

std::size_t count_lines(const std::filesystem::path& p)
{
    std::ifstream ifs(p);
    std::size_t count = 0;
    std::string line;
    while (std::getline(ifs, line))
        ++count;
    return count;
}

class SingleThreadAssertSink final : public flux::Sink {
 public:
    bool write(std::span<const std::string_view> ls) noexcept override
    {
        check_owner();
        lines_written_.fetch_add(ls.size(), std::memory_order_relaxed);
        return true;
    }

    bool flush() noexcept override
    {
        check_owner();
        flushes_.fetch_add(1, std::memory_order_relaxed);
        return true;
    }

    std::string name() const override { return "single-thread-assert"; }
    bool ok() const noexcept { return !violation_.load(std::memory_order_acquire); }
    std::uint64_t lines_written() const noexcept { return lines_written_.load(std::memory_order_relaxed); }

 private:
    void check_owner() noexcept
    {
        const auto id = std::this_thread::get_id();
        std::lock_guard lock(mu_);
        if (!has_owner_) {
            owner_ = id;
            has_owner_ = true;
        } else if (owner_ != id) {
            violation_.store(true, std::memory_order_release);
        }
    }

    std::mutex mu_;
    bool has_owner_{false};
    std::thread::id owner_{};
    std::atomic_bool violation_{false};
    std::atomic_uint64_t lines_written_{0};
    std::atomic_uint64_t flushes_{0};
};

void test_concurrent_get_unique_address()
{
    constexpr int kThreads = 8;
    std::vector<flux::Logger*> ptrs(kThreads, nullptr);
    std::vector<std::thread> workers;
    workers.reserve(kThreads);
    for (int t = 0; t < kThreads; ++t) {
        workers.emplace_back([&, t] { ptrs[t] = &flux::get("shared-logger-name"); });
    }
    for (auto& w : workers)
        w.join();
    for (int t = 1; t < kThreads; ++t) {
        FLUX_CHECK(ptrs[t] == ptrs[0]);
    }
}

void test_multithread_block_zero_loss()
{
    const auto dir = make_temp_dir("block");
    const auto log_path = dir / "block.log";

    flux::Config cfg;
    cfg.queue_items = 4096;
    cfg.flush_interval = std::chrono::milliseconds(50);
    cfg.sinks = {flux::make_file_sink(log_path.string(), std::nullopt, 1 << 18)};
    flux::init(std::move(cfg));

    auto& lg = flux::get("mt-block");
    lg.set_level(flux::Level::Info);
    lg.set_overflow(flux::OverflowPolicy::Block);

    const auto before = flux::stats();
    constexpr int kThreads = 8;
    constexpr int kPerThread = 10000;
    std::vector<std::thread> workers;
    workers.reserve(kThreads);
    for (int t = 0; t < kThreads; ++t) {
        workers.emplace_back([&, t] {
            for (int i = 0; i < kPerThread; ++i)
                FLUX_INFO(lg, "t={} i={}", t, i);
        });
    }
    for (auto& w : workers)
        w.join();

    flux::shutdown(std::chrono::seconds(10));
    const auto after = flux::stats();
    const std::uint64_t expected = static_cast<std::uint64_t>(kThreads) * kPerThread;

    FLUX_CHECK(after.accepted - before.accepted == expected);
    FLUX_CHECK(after.queue_dropped - before.queue_dropped == 0);
    FLUX_CHECK(after.persisted.at(log_path.string()) == expected);
    FLUX_CHECK(count_lines(log_path) == expected);

    std::filesystem::remove_all(dir);
}

void test_concurrent_flush_stats_and_mutators()
{
    auto sink = std::make_shared<SingleThreadAssertSink>();
    flux::Config cfg;
    cfg.queue_items = 2048;
    cfg.flush_interval = std::chrono::milliseconds(20);
    cfg.sinks = {sink};
    flux::init(std::move(cfg));

    auto& lg = flux::get("mt-mut");
    lg.set_level(flux::Level::Trace);
    lg.set_overflow(flux::OverflowPolicy::DropNewest);

    std::atomic_bool stop{false};
    std::vector<std::thread> producers;
    for (int t = 0; t < 4; ++t) {
        producers.emplace_back([&, t] {
            for (int i = 0; i < 8000; ++i)
                FLUX_INFO(lg, "producer={} seq={}", t, i);
        });
    }

    std::thread control([&] {
        int iter = 0;
        while (!stop.load(std::memory_order_relaxed)) {
            flux::flush(std::chrono::milliseconds(100));
            (void)flux::stats();
            lg.set_level((iter % 2 == 0) ? flux::Level::Info : flux::Level::Debug);
            lg.set_overflow((iter % 3 == 0) ? flux::OverflowPolicy::Block : flux::OverflowPolicy::DropNewest);
            sink->set_level((iter % 2 == 0) ? flux::Level::Trace : flux::Level::Info);
            sink->set_fsync((iter % 2 == 0) ? flux::FsyncPolicy::Never : flux::FsyncPolicy::OnRotation);
            ++iter;
            std::this_thread::yield();
        }
    });

    for (auto& p : producers)
        p.join();
    stop.store(true, std::memory_order_relaxed);
    control.join();

    flux::shutdown(std::chrono::seconds(5));
    FLUX_CHECK(sink->ok());
    FLUX_CHECK(sink->lines_written() > 0);
}

void test_emit_racing_shutdown_and_reinit()
{
    const auto dir = make_temp_dir("reinit");
    auto& lg = flux::get("mt-reinit");
    lg.set_level(flux::Level::Info);
    lg.set_overflow(flux::OverflowPolicy::DropNewest);

    std::atomic_bool stop{false};
    std::vector<std::thread> producers;
    for (int t = 0; t < 4; ++t) {
        producers.emplace_back([&, t] {
            std::uint64_t seq = 0;
            while (!stop.load(std::memory_order_relaxed)) {
                FLUX_INFO(lg, "race t={} seq={}", t, seq++);
                if ((seq & 63) == 0) std::this_thread::yield();
            }
        });
    }

    // Redirect stderr temporarily so pre_init/post_shutdown fallback writes don't spam test output.
    const auto devnull = dir / "stderr.tmp";
    FILE* old_stderr_copy = nullptr;
    const int saved_fd = ::dup(STDERR_FILENO);
    old_stderr_copy = std::fopen(devnull.c_str(), "w");
    if (old_stderr_copy) ::dup2(::fileno(old_stderr_copy), STDERR_FILENO);

    for (int round = 0; round < 5; ++round) {
        auto sink = std::make_shared<SingleThreadAssertSink>();
        flux::Config cfg;
        cfg.queue_items = 512;
        cfg.flush_interval = std::chrono::milliseconds(10);
        cfg.sinks = {sink};
        flux::init(std::move(cfg));
        std::this_thread::sleep_for(std::chrono::milliseconds(15));
        flux::flush(std::chrono::milliseconds(200));
        flux::shutdown(std::chrono::seconds(5));
        FLUX_CHECK(sink->ok());
    }

    stop.store(true, std::memory_order_relaxed);
    for (auto& p : producers)
        p.join();

    if (saved_fd >= 0) {
        ::dup2(saved_fd, STDERR_FILENO);
        ::close(saved_fd);
    }
    if (old_stderr_copy) std::fclose(old_stderr_copy);
    std::filesystem::remove_all(dir);
}
}  // namespace

int main()
{
    test_concurrent_get_unique_address();
    test_multithread_block_zero_loss();
    test_concurrent_flush_stats_and_mutators();
    test_emit_racing_shutdown_and_reinit();
    std::cout << "test_concurrency PASSED\n";
    return 0;
}
