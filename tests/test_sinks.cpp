#include <unistd.h>
#include <array>
#include <chrono>
#include <cstdlib>
#include <ctime>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <string>
#include <string_view>
#include <vector>
#include <sink.hpp>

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
               ("flux-test-sinks-" + std::string(tag) + "-" + std::to_string(::getpid()));
    std::filesystem::remove_all(dir);
    std::filesystem::create_directories(dir);
    return dir;
}

std::string read_all(const std::filesystem::path& p)
{
    std::ifstream ifs(p, std::ios::binary);
    return std::string(std::istreambuf_iterator<char>(ifs), std::istreambuf_iterator<char>());
}

std::chrono::system_clock::time_point make_local_tp(int year, int month, int day, int hour, int min, int sec)
{
    std::tm tm{};
    tm.tm_year = year - 1900;
    tm.tm_mon = month - 1;
    tm.tm_mday = day;
    tm.tm_hour = hour;
    tm.tm_min = min;
    tm.tm_sec = sec;
    tm.tm_isdst = -1;
    return std::chrono::system_clock::from_time_t(std::mktime(&tm));
}

void test_rotating_keep_and_exact_boundary()
{
    const auto dir = make_temp_dir("rot");
    const auto base = (dir / "app.log").string();

    auto sink = flux::make_rotating_file_sink(base, flux::Rotate{.max_size = 100, .keep = 2}, 1024);
    sink->set_fsync(flux::FsyncPolicy::OnRotation);

    // Exactly 100 bytes should NOT rotate.
    std::string line50(49, 'a');
    line50.push_back('\n');
    std::array<std::string_view, 1> batch{line50};
    FLUX_CHECK(sink->write(batch));
    FLUX_CHECK(sink->write(batch));
    FLUX_CHECK(sink->flush());
    FLUX_CHECK(std::filesystem::exists(base));
    FLUX_CHECK(!std::filesystem::exists(base + ".1"));

    // Next 50B triggers rotation #1: active -> .1
    std::string line50_b(49, 'b');
    line50_b.push_back('\n');
    batch[0] = line50_b;
    FLUX_CHECK(sink->write(batch));
    FLUX_CHECK(sink->flush());
    FLUX_CHECK(std::filesystem::exists(base + ".1"));
    FLUX_CHECK(!std::filesystem::exists(base + ".2"));

    // Two more 60B writes trigger rotations #2 and #3; keep=2 ensures .3 never exists.
    std::string line60_c(59, 'c');
    line60_c.push_back('\n');
    std::string line60_d(59, 'd');
    line60_d.push_back('\n');
    batch[0] = line60_c;
    FLUX_CHECK(sink->write(batch));
    FLUX_CHECK(sink->flush());
    batch[0] = line60_d;
    FLUX_CHECK(sink->write(batch));
    FLUX_CHECK(sink->flush());

    FLUX_CHECK(std::filesystem::exists(base));
    FLUX_CHECK(std::filesystem::exists(base + ".1"));
    FLUX_CHECK(std::filesystem::exists(base + ".2"));
    FLUX_CHECK(!std::filesystem::exists(base + ".3"));
    FLUX_CHECK(read_all(base) == line60_d);
    FLUX_CHECK(read_all(base + ".1") == line60_c);
    FLUX_CHECK(read_all(base + ".2") == line50_b);

    std::filesystem::remove_all(dir);
}

void test_rotating_keep_zero()
{
    const auto dir = make_temp_dir("rot0");
    const auto base = (dir / "zero.log").string();

    auto sink = flux::make_rotating_file_sink(base, flux::Rotate{.max_size = 50, .keep = 0}, 1024);
    std::string msg1(40, '1');
    msg1.push_back('\n');
    std::string msg2(40, '2');
    msg2.push_back('\n');
    std::array<std::string_view, 1> batch{msg1};
    FLUX_CHECK(sink->write(batch));
    FLUX_CHECK(sink->flush());

    batch[0] = msg2;
    FLUX_CHECK(sink->write(batch));
    FLUX_CHECK(sink->flush());

    FLUX_CHECK(std::filesystem::exists(base));
    FLUX_CHECK(!std::filesystem::exists(base + ".1"));
    FLUX_CHECK(read_all(base) == msg2);

    std::filesystem::remove_all(dir);
}

void test_daily_rollover_cleanup_and_paths()
{
    const auto dir = make_temp_dir("daily.v1");
    auto now_tp = make_local_tp(2026, 11, 1, 23, 59, 50);
    auto clock = [&]() { return now_tp; };

    // Case 1: extension insertion + keep=1 deletes 11-01 on 11-03
    {
        auto sink = flux::make_daily_file_sink((dir / "trade.log").string(), 1, clock);
        sink->set_fsync(flux::FsyncPolicy::OnRotation);
        std::array<std::string_view, 1> batch{"day1\n"};
        FLUX_CHECK(sink->write(batch));
        FLUX_CHECK(sink->flush());
        FLUX_CHECK(sink->name() == (dir / "trade.2026-11-01.log").string());

        now_tp = make_local_tp(2026, 11, 2, 0, 0, 10);
        batch[0] = "day2\n";
        FLUX_CHECK(sink->write(batch));
        FLUX_CHECK(sink->flush());
        FLUX_CHECK(std::filesystem::exists(dir / "trade.2026-11-01.log"));
        FLUX_CHECK(std::filesystem::exists(dir / "trade.2026-11-02.log"));
        FLUX_CHECK(read_all(dir / "trade.2026-11-01.log") == "day1\n");
        FLUX_CHECK(read_all(dir / "trade.2026-11-02.log") == "day2\n");

        now_tp = make_local_tp(2026, 11, 3, 0, 0, 10);
        batch[0] = "day3\n";
        FLUX_CHECK(sink->write(batch));
        FLUX_CHECK(sink->flush());
        FLUX_CHECK(!std::filesystem::exists(dir / "trade.2026-11-01.log"));
        FLUX_CHECK(std::filesystem::exists(dir / "trade.2026-11-02.log"));
        FLUX_CHECK(std::filesystem::exists(dir / "trade.2026-11-03.log"));
        FLUX_CHECK(read_all(dir / "trade.2026-11-03.log") == "day3\n");
    }

    // Case 2: {d} placeholder and dotted parent dir without extension
    {
        now_tp = make_local_tp(2026, 11, 5, 12, 0, 0);
        auto s_placeholder = flux::make_daily_file_sink((dir / "custom-{d}.txt").string(), 0, clock);
        std::array<std::string_view, 1> batch{"ph\n"};
        FLUX_CHECK(s_placeholder->write(batch));
        FLUX_CHECK(s_placeholder->flush());
        FLUX_CHECK(std::filesystem::exists(dir / "custom-2026-11-05.txt"));

        auto s_noext = flux::make_daily_file_sink((dir / "plain").string(), 0, clock);
        FLUX_CHECK(s_noext->write(batch));
        FLUX_CHECK(s_noext->flush());
        FLUX_CHECK(std::filesystem::exists(dir / "plain.2026-11-05"));
    }

    std::filesystem::remove_all(dir);
}

void test_file_sink_writev_and_iov_chunking()
{
    const auto dir = make_temp_dir("writev");
    const auto path = (dir / "iov.log").string();

    // Small buffer threshold (64B) forces writev_all on buffered + incoming spans.
    auto sink = flux::make_file_sink(path, std::nullopt, 64);
    std::string expected;

    // 1. Partial buffer (<64B) followed by incoming spans crossing threshold (buf + ls -> writev).
    std::string head(30, 'H');
    head.push_back('\n');
    std::array<std::string_view, 1> first{head};
    FLUX_CHECK(sink->write(first));
    expected += head;

    std::string part1(25, 'X');
    part1.push_back('\n');
    std::string part2(25, 'Y');
    part2.push_back('\n');
    std::array<std::string_view, 3> second{part1, std::string_view{}, part2};
    FLUX_CHECK(sink->write(second));
    expected += part1;
    expected += part2;
    // writev already flushed directly to fd without calling sink->flush().
    FLUX_CHECK(read_all(path) == expected);

    // 2. >64 spans in one write() exercises kMaxIov chunking with pre-buffered data.
    std::string pre = "prefix\n";
    std::array<std::string_view, 1> pre_batch{pre};
    FLUX_CHECK(sink->write(pre_batch));
    expected += pre;

    std::vector<std::string> storage;
    std::vector<std::string_view> many;
    storage.reserve(150);
    many.reserve(150);
    for (int i = 0; i < 150; ++i) {
        storage.push_back("line-" + std::to_string(i) + "\n");
        many.emplace_back(storage.back());
        expected += storage.back();
    }
    FLUX_CHECK(sink->write(many));
    FLUX_CHECK(read_all(path) == expected);

    std::filesystem::remove_all(dir);
}
}  // namespace

int main()
{
    test_rotating_keep_and_exact_boundary();
    test_rotating_keep_zero();
    test_daily_rollover_cleanup_and_paths();
    test_file_sink_writev_and_iov_chunking();
    std::cout << "test_sinks PASSED\n";
    return 0;
}
