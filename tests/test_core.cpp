#include <sys/wait.h>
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
#include <stdexcept>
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
               ("flux-test-core-" + std::string(tag) + "-" + std::to_string(::getpid()));
    std::filesystem::remove_all(dir);
    std::filesystem::create_directories(dir);
    return dir;
}

std::vector<std::string> read_lines(const std::filesystem::path& p)
{
    std::ifstream ifs(p);
    std::vector<std::string> lines;
    std::string line;
    while (std::getline(ifs, line))
        lines.push_back(std::move(line));
    return lines;
}

class ThreadCheckSink final : public flux::Sink {
 public:
    bool write(std::span<const std::string_view> ls) noexcept override
    {
        record_thread();
        for (auto s : ls)
            buffered_.append(s);
        return true;
    }

    bool flush() noexcept override
    {
        record_thread();
        std::lock_guard lock(mu_);
        flushed_ += buffered_;
        buffered_.clear();
        ++flush_calls_;
        return true;
    }

    std::string name() const override { return "thread-check"; }

    bool single_thread_ok() const noexcept { return !multi_thread_violation_.load(std::memory_order_acquire); }

    std::string flushed_text() const
    {
        std::lock_guard lock(mu_);
        return flushed_;
    }

    std::size_t flush_calls() const
    {
        std::lock_guard lock(mu_);
        return flush_calls_;
    }

 private:
    void record_thread() noexcept
    {
        const auto id = std::this_thread::get_id();
        std::lock_guard lock(tid_mu_);
        if (!has_tid_) {
            owner_tid_ = id;
            has_tid_ = true;
        } else if (owner_tid_ != id) {
            multi_thread_violation_.store(true, std::memory_order_release);
        }
    }

    mutable std::mutex tid_mu_;
    bool has_tid_{false};
    std::thread::id owner_tid_{};
    std::atomic_bool multi_thread_violation_{false};

    std::string buffered_;
    mutable std::mutex mu_;
    std::string flushed_;
    std::size_t flush_calls_{0};
};

class SlowSink final : public flux::Sink {
 public:
    explicit SlowSink(std::chrono::milliseconds delay) : delay_(delay) {}
    bool write(std::span<const std::string_view>) noexcept override
    {
        std::this_thread::sleep_for(delay_);
        return true;
    }
    bool flush() noexcept override { return true; }
    std::string name() const override { return "slow"; }

 private:
    std::chrono::milliseconds delay_;
};

void test_config_validation()
{
    bool threw = false;
    try {
        flux::Config cfg;
        flux::init(std::move(cfg));
    } catch (const std::invalid_argument&) {
        threw = true;
    }
    FLUX_CHECK(threw);

    threw = false;
    try {
        flux::Config cfg;
        cfg.sinks = {nullptr};
        flux::init(std::move(cfg));
    } catch (const std::invalid_argument&) {
        threw = true;
    }
    FLUX_CHECK(threw);

    threw = false;
    try {
        flux::Config cfg;
        cfg.queue_items = 100;
        cfg.sinks = {flux::make_stdout_sink()};
        flux::init(std::move(cfg));
    } catch (const std::invalid_argument&) {
        threw = true;
    }
    FLUX_CHECK(threw);

    threw = false;
    try {
        flux::Config cfg;
        cfg.flush_interval = std::chrono::milliseconds(-1);
        cfg.sinks = {flux::make_stdout_sink()};
        flux::init(std::move(cfg));
    } catch (const std::invalid_argument&) {
        threw = true;
    }
    FLUX_CHECK(threw);
}

void test_messages_and_pattern()
{
    const auto dir = make_temp_dir("msg");
    const auto p1 = dir / "default.log";
    const auto p2 = dir / "pattern.log";

    {
        flux::Config cfg;
        cfg.queue_items = 1024;
        cfg.sinks = {flux::make_file_sink(p1.string())};
        flux::init(std::move(cfg));

        bool double_init_threw = false;
        try {
            flux::Config cfg2;
            cfg2.sinks = {flux::make_stdout_sink()};
            flux::init(std::move(cfg2));
        } catch (const std::logic_error&) {
            double_init_threw = true;
        }
        FLUX_CHECK(double_init_threw);

        auto& lg = flux::get("core");
        lg.set_level(flux::Level::Info);
        lg.set_overflow(flux::OverflowPolicy::Block);

        const auto before = flux::stats();
        FLUX_DEBUG(lg, "filtered out {}", 1);
        FLUX_INFO(lg, "{}", "");
        FLUX_INFO(lg, "oid={} px={}", 42, 1.5);
        std::string exact256(256, 'A');
        std::string spill500(500, 'B');
        std::string huge(70000, 'C');
        FLUX_INFO(lg, "{}", exact256);
        FLUX_INFO(lg, "{}", spill500);
        FLUX_INFO(lg, "{}", huge);
        flux::shutdown(std::chrono::seconds(5));

        const auto after = flux::stats();
        FLUX_CHECK(after.accepted - before.accepted == 5);
        FLUX_CHECK(after.oversize_truncated - before.oversize_truncated == 1);
        FLUX_CHECK(after.persisted.at(p1.string()) == 5);

        const auto lines = read_lines(p1);
        FLUX_CHECK(lines.size() == 5);
        FLUX_CHECK(lines[1].find("[info]") != std::string::npos);
        FLUX_CHECK(lines[1].find("[core]") != std::string::npos);
        FLUX_CHECK(lines[1].find("test_core.cpp:") != std::string::npos);
        FLUX_CHECK(lines[1].ends_with("oid=42 px=1.5"));
        FLUX_CHECK(lines[2].ends_with(exact256));
        FLUX_CHECK(lines[3].ends_with(spill500));
        FLUX_CHECK(lines[4].ends_with(std::string(65535, 'C')));
    }

    // Re-init with custom pattern and sink level filter
    {
        auto sink = flux::make_file_sink(p2.string());
        sink->set_level(flux::Level::Warn);
        flux::Config cfg;
        cfg.queue_items = 1024;
        cfg.pattern = "{ts}|{level}|{name}|{file}:{line}|{msg}";
        cfg.sinks = {sink};
        flux::init(std::move(cfg));

        auto& lg = flux::get("pat");
        lg.set_level(flux::Level::Info);
        lg.set_overflow(flux::OverflowPolicy::Block);
        const auto before = flux::stats();
        FLUX_INFO(lg, "sink-filtered-1");
        FLUX_WARN(lg, "kept={}", 7);
        FLUX_WARN(lg, "kept={}", 8);
        FLUX_INFO(lg, "sink-filtered-2");
        FLUX_ERROR(lg, "kept={}", 9);
        flux::shutdown(std::chrono::seconds(5));

        const auto after = flux::stats();
        FLUX_CHECK(after.sink_filtered - before.sink_filtered == 2);
        FLUX_CHECK(after.persisted.at(p2.string()) == 3);
        const auto lines = read_lines(p2);
        FLUX_CHECK(lines.size() == 3);
        FLUX_CHECK(lines[0].find("|warn|pat|test_core.cpp:") != std::string::npos);
        FLUX_CHECK(lines[0].ends_with("|kept=7"));
        FLUX_CHECK(lines[1].ends_with("|kept=8"));
        FLUX_CHECK(lines[2].find("|error|pat|test_core.cpp:") != std::string::npos);
        FLUX_CHECK(lines[2].ends_with("|kept=9"));
    }

    std::filesystem::remove_all(dir);
}

void test_sync_flush_and_single_backend_thread()
{
    auto sink = std::make_shared<ThreadCheckSink>();
    flux::Config cfg;
    cfg.queue_items = 1024;
    cfg.flush_interval = std::chrono::seconds(60);
    cfg.sinks = {sink};
    flux::init(std::move(cfg));

    auto& lg = flux::get("flush-sync");
    lg.set_overflow(flux::OverflowPolicy::Block);
    for (int i = 0; i < 10; ++i)
        FLUX_INFO(lg, "msg-{}", i);

    flux::flush(std::chrono::seconds(2));
    const auto text = sink->flushed_text();
    FLUX_CHECK(text.find("msg-0") != std::string::npos);
    FLUX_CHECK(text.find("msg-9") != std::string::npos);
    FLUX_CHECK(sink->single_thread_ok());

    flux::shutdown(std::chrono::seconds(5));
    FLUX_CHECK(sink->single_thread_ok());
}

void test_periodic_flush_interval()
{
    const auto dir = make_temp_dir("periodic");
    const auto log_path = dir / "periodic.log";

    flux::Config cfg;
    cfg.queue_items = 1024;
    cfg.flush_interval = std::chrono::milliseconds(30);
    cfg.sinks = {flux::make_file_sink(log_path.string(), std::nullopt, 1 << 20)};
    flux::init(std::move(cfg));

    auto& lg = flux::get("periodic");
    lg.set_overflow(flux::OverflowPolicy::Block);
    FLUX_INFO(lg, "periodic-visible-before-shutdown");

    // Do NOT call flush() or shutdown() yet; periodic flush_interval must persist it.
    bool visible = false;
    for (int attempt = 0; attempt < 40; ++attempt) {
        std::this_thread::sleep_for(std::chrono::milliseconds(15));
        const auto lines = read_lines(log_path);
        if (!lines.empty() && lines[0].find("periodic-visible-before-shutdown") != std::string::npos) {
            visible = true;
            break;
        }
    }
    FLUX_CHECK(visible);

    flux::shutdown(std::chrono::seconds(5));
    std::filesystem::remove_all(dir);
}

void test_shutdown_timeout_abandons_queue()
{
    auto slow = std::make_shared<SlowSink>(std::chrono::milliseconds(80));
    flux::Config cfg;
    cfg.queue_items = 2048;
    cfg.flush_interval = std::chrono::milliseconds(200);
    cfg.sinks = {slow};
    flux::init(std::move(cfg));

    auto& lg = flux::get("timeout");
    lg.set_overflow(flux::OverflowPolicy::DropNewest);
    const auto before = flux::stats();
    for (int i = 0; i < 1500; ++i)
        FLUX_INFO(lg, "slow-{}", i);

    const auto start = std::chrono::steady_clock::now();
    flux::shutdown(std::chrono::milliseconds(30));
    const auto elapsed = std::chrono::steady_clock::now() - start;
    const auto after = flux::stats();

    FLUX_CHECK(elapsed < std::chrono::seconds(2));
    FLUX_CHECK(after.shutdown_abandoned > before.shutdown_abandoned);
}

void test_uncalled_shutdown_destructor_fallback()
{
#if !defined(__SANITIZE_THREAD__)
    const auto dir = make_temp_dir("dtor");
    const auto log_path = dir / "fallback.log";

    const pid_t pid = ::fork();
    FLUX_CHECK(pid >= 0);
    if (pid == 0) {
        flux::Config cfg;
        cfg.queue_items = 1024;
        cfg.sinks = {flux::make_file_sink(log_path.string())};
        flux::init(std::move(cfg));
        auto& lg = flux::get("dtor");
        lg.set_overflow(flux::OverflowPolicy::Block);
        FLUX_INFO(lg, "flushed-by-state-destructor");
        // Intentionally omit flux::shutdown(); normal exit runs static State destructor.
        std::exit(0);
    }

    int status = 0;
    FLUX_CHECK(::waitpid(pid, &status, 0) == pid);
    FLUX_CHECK(WIFEXITED(status) && WEXITSTATUS(status) == 0);
    const auto lines = read_lines(log_path);
    FLUX_CHECK(lines.size() == 1);
    FLUX_CHECK(lines[0].find("flushed-by-state-destructor") != std::string::npos);

    std::filesystem::remove_all(dir);
#endif
}
}  // namespace

int main()
{
    test_config_validation();
    test_messages_and_pattern();
    test_sync_flush_and_single_backend_thread();
    test_periodic_flush_interval();
    test_shutdown_timeout_abandons_queue();
    test_uncalled_shutdown_destructor_fallback();
    std::cout << "test_core PASSED\n";
    return 0;
}
