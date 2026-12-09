#include <tsdb/engine.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <iomanip>
#include <iostream>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include <fcntl.h>
#include <sys/file.h>
#include <sys/resource.h>
#include <sys/wait.h>
#include <unistd.h>

using namespace tsdb;
namespace fs = std::filesystem;
using Clock = std::chrono::steady_clock;

namespace {

constexpr std::size_t kProcesses = 4;

struct Options {
  fs::path root;
  std::size_t series = 100;
  std::size_t batch = 10;
  std::uint64_t initial_records = 200;
  std::uint64_t append_records = 0;
  std::size_t append_seconds = 0;
  std::size_t query_ids = 100;
  std::size_t points_per_id = 1;
  std::size_t query_repeats = 3;
  std::size_t legacy_batches = 0;
  bool course = false;
  bool course_plan = false;
};

struct PhaseResult {
  std::uint64_t points = 0;
  std::uint64_t atomic_batches = 0;
  double seconds = 0;
};

bool Number(const char* text, std::uint64_t& out) {
  if (text == nullptr || *text == '\0') return false;
  char* end = nullptr;
  errno = 0;
  const auto value = std::strtoull(text, &end, 10);
  if (errno != 0 || end == text || *end != '\0') return false;
  out = value;
  return true;
}

bool WriteAll(int fd, const void* data, std::size_t size) {
  auto* bytes = static_cast<const char*>(data);
  while (size != 0) {
    const auto written = ::write(fd, bytes, size);
    if (written < 0 && errno == EINTR) continue;
    if (written <= 0) return false;
    bytes += written;
    size -= static_cast<std::size_t>(written);
  }
  return true;
}

bool ReadAll(int fd, void* data, std::size_t size) {
  auto* bytes = static_cast<char*>(data);
  while (size != 0) {
    const auto read = ::read(fd, bytes, size);
    if (read < 0 && errno == EINTR) continue;
    if (read <= 0) return false;
    bytes += read;
    size -= static_cast<std::size_t>(read);
  }
  return true;
}

std::vector<DataPoint> MakeBatch(std::size_t writer, std::size_t series,
                                 std::uint64_t offset, std::size_t count) {
  const auto local_series = series / kProcesses;
  std::vector<DataPoint> points;
  points.reserve(count);
  for (std::size_t index = 0; index < count; ++index) {
    const auto sequence = offset + index;
    const auto local = sequence % local_series;
    const auto timestamp = sequence / local_series + 1;
    const auto id = static_cast<SeriesId>(writer + 1 + kProcesses * local);
    points.push_back({id, static_cast<std::int64_t>(timestamp),
                      static_cast<double>(timestamp)});
  }
  return points;
}

bool Send(int fd, const std::vector<DataPoint>& points) {
  const auto count = static_cast<std::uint32_t>(points.size());
  return WriteAll(fd, &count, sizeof(count)) &&
         WriteAll(fd, points.data(), points.size() * sizeof(DataPoint));
}

bool Receive(int fd, std::vector<DataPoint>& points, std::size_t maximum) {
  std::uint32_t count = 0;
  if (!ReadAll(fd, &count, sizeof(count)) || count > maximum) return false;
  points.resize(count);
  return ReadAll(fd, points.data(), points.size() * sizeof(DataPoint));
}

void Usage() {
  std::cerr
      << "mp_write_bench --root DIR [--series N] [--batch N] "
         "[--initial-records N] [--append-records N] [--append-seconds N] "
         "[--query-ids N] [--points-per-id N] [--query-repeats N] "
         "[--batches N] [--course] [--course-plan]\n";
}

bool Parse(int argc, char** argv, Options& options) {
  for (int index = 1; index < argc; ++index) {
    const std::string key = argv[index];
    if (key == "--course") {
      options.course = true;
      continue;
    }
    if (key == "--course-plan") {
      options.course_plan = true;
      continue;
    }
    if (index + 1 >= argc) return false;
    const char* value = argv[++index];
    if (key == "--root") {
      options.root = value;
      continue;
    }
    std::uint64_t number = 0;
    if (!Number(value, number)) return false;
    if (key == "--series") options.series = static_cast<std::size_t>(number);
    else if (key == "--batch") options.batch = static_cast<std::size_t>(number);
    else if (key == "--initial-records") options.initial_records = number;
    else if (key == "--append-records") options.append_records = number;
    else if (key == "--append-seconds") options.append_seconds = static_cast<std::size_t>(number);
    else if (key == "--query-ids") options.query_ids = static_cast<std::size_t>(number);
    else if (key == "--points-per-id") options.points_per_id = static_cast<std::size_t>(number);
    else if (key == "--query-repeats") options.query_repeats = static_cast<std::size_t>(number);
    else if (key == "--batches") options.legacy_batches = static_cast<std::size_t>(number);
    else return false;
  }

  if (options.course || options.course_plan) {
    options.series = 10'000;
    options.batch = 5'000;
    options.initial_records = 800'000'000;
    options.append_records = 400'000'000;
    options.append_seconds = 7'200;
    options.query_ids = 100;
    options.points_per_id = 100'000;
    options.query_repeats = 3;
  } else if (options.legacy_batches != 0) {
    options.initial_records = static_cast<std::uint64_t>(options.legacy_batches) *
                              options.batch * kProcesses;
  }

  const bool counts_valid = options.initial_records % kProcesses == 0 &&
                            options.append_records % kProcesses == 0;
  return !options.root.empty() && options.series >= kProcesses &&
         options.series % kProcesses == 0 && options.batch != 0 &&
         options.batch <= 1'000'000 && options.query_ids != 0 &&
         options.query_ids <= options.series && options.points_per_id != 0 &&
         options.query_repeats != 0 && counts_valid;
}

void PrintPlan(const Options& options) {
  const auto estimated_payload =
      (options.initial_records + options.append_records) * sizeof(DataPoint);
  std::cout << "{\"benchmark\":\"course-1203\",\"execution\":\"plan-only\""
            << ",\"writer_processes\":4,\"atomic_unit\":\"barrier_write_batch\""
            << ",\"initial_records\":" << options.initial_records
            << ",\"append_records\":" << options.append_records
            << ",\"append_seconds\":" << options.append_seconds
            << ",\"series\":" << options.series
            << ",\"producer_batch_points\":" << options.batch
            << ",\"atomic_batch_points\":" << options.batch * kProcesses
            << ",\"query_ids\":" << options.query_ids
            << ",\"points_per_id\":" << options.points_per_id
            << ",\"estimated_unencoded_payload_bytes\":" << estimated_payload
            << ",\"same_directory_engine_owners\":1"
            << ",\"correctness_model\":\"single coordinator owns Engine; four producers synchronize at each atomic batch barrier\"}"
            << '\n';
}

double Percentile(std::vector<double> values, double percentile) {
  if (values.empty()) return 0;
  std::sort(values.begin(), values.end());
  const auto index = static_cast<std::size_t>(
      std::ceil(percentile * static_cast<double>(values.size())) - 1);
  return values[std::min(index, values.size() - 1)];
}

std::uint64_t DiskBytes(const fs::path& root) {
  std::uint64_t total = 0;
  std::error_code error;
  for (fs::recursive_directory_iterator it(root, error), end; !error && it != end;
       it.increment(error)) {
    if (it->is_regular_file(error)) total += it->file_size(error);
  }
  return total;
}

Result<PhaseResult> RunPhase(Engine& db, const Options& options,
                             const char* phase,
                             std::uint64_t per_writer_offset,
                             std::uint64_t total_records,
                             std::size_t duration_seconds) {
  PhaseResult result;
  if (total_records == 0) return Result<PhaseResult>::Success(result);
  const auto per_writer_total = total_records / kProcesses;
  const auto rounds = (per_writer_total + options.batch - 1) / options.batch;

  std::array<std::array<int, 2>, kProcesses - 1> pipes{};
  for (auto& pipe : pipes) {
    if (::pipe(pipe.data()) != 0) {
      return Result<PhaseResult>::Failure(ErrorCode::PersistenceError,
                                          "cannot create producer pipe");
    }
  }

  std::vector<pid_t> children;
  for (std::size_t writer = 1; writer < kProcesses; ++writer) {
    const auto child = ::fork();
    if (child < 0) {
      return Result<PhaseResult>::Failure(ErrorCode::PersistenceError,
                                          "cannot fork producer");
    }
    if (child == 0) {
      for (std::size_t other = 0; other < pipes.size(); ++other) {
        ::close(pipes[other][0]);
        if (other != writer - 1) ::close(pipes[other][1]);
      }
      auto remaining = per_writer_total;
      auto offset = per_writer_offset;
      while (remaining != 0) {
        const auto count = static_cast<std::size_t>(
            std::min<std::uint64_t>(remaining, options.batch));
        const auto points = MakeBatch(writer, options.series, offset, count);
        if (!Send(pipes[writer - 1][1], points)) ::_exit(3);
        remaining -= count;
        offset += count;
      }
      ::close(pipes[writer - 1][1]);
      ::_exit(0);
    }
    children.push_back(child);
  }

  for (auto& pipe : pipes) ::close(pipe[1]);
  const auto started = Clock::now();
  auto remaining = per_writer_total;
  auto offset = per_writer_offset;
  const auto progress_interval = std::max<std::uint64_t>(1, rounds / 20);
  for (std::uint64_t round = 0; round < rounds; ++round) {
    if (duration_seconds != 0) {
      const auto target = started + std::chrono::duration_cast<Clock::duration>(
          std::chrono::duration<double>(static_cast<double>(duration_seconds) *
                                        round / rounds));
      std::this_thread::sleep_until(target);
    }
    const auto own_count = static_cast<std::size_t>(
        std::min<std::uint64_t>(remaining, options.batch));
    std::vector<DataPoint> atomic_batch;
    atomic_batch.reserve(own_count * kProcesses);
    auto own = MakeBatch(0, options.series, offset, own_count);
    atomic_batch.insert(atomic_batch.end(), own.begin(), own.end());
    for (std::size_t writer = 0; writer < pipes.size(); ++writer) {
      std::vector<DataPoint> producer;
      if (!Receive(pipes[writer][0], producer, options.batch)) {
        return Result<PhaseResult>::Failure(ErrorCode::PersistenceError,
                                            "producer protocol failure");
      }
      atomic_batch.insert(atomic_batch.end(), producer.begin(), producer.end());
    }
    const auto written = db.WriteBatch(atomic_batch);
    if (!written) {
      return Result<PhaseResult>::Failure(written.error().code,
                                          written.error().message);
    }
    result.points += atomic_batch.size();
    ++result.atomic_batches;
    remaining -= own_count;
    offset += own_count;
    if ((round + 1) % progress_interval == 0 || round + 1 == rounds) {
      const auto elapsed =
          std::chrono::duration<double>(Clock::now() - started).count();
      std::cerr << "{\"phase\":\"" << phase << "\",\"round\":"
                << round + 1 << ",\"rounds\":" << rounds
                << ",\"points\":" << result.points
                << ",\"elapsed_seconds\":" << elapsed << "}\n";
    }
  }

  for (auto& pipe : pipes) ::close(pipe[0]);
  for (const auto child : children) {
    int status = 0;
    if (::waitpid(child, &status, 0) != child || !WIFEXITED(status) ||
        WEXITSTATUS(status) != 0) {
      return Result<PhaseResult>::Failure(ErrorCode::PersistenceError,
                                          "producer exited unsuccessfully");
    }
  }
  result.seconds = std::chrono::duration<double>(Clock::now() - started).count();
  return Result<PhaseResult>::Success(result);
}

Result<std::uint64_t> QueryRange(Engine& db, const std::set<SeriesId>& ids,
                                 std::int64_t start, std::int64_t end) {
  auto cursor = db.Scan(ids, start, end);
  if (!cursor) {
    return Result<std::uint64_t>::Failure(cursor.error().code,
                                          cursor.error().message);
  }
  std::uint64_t count = 0;
  for (;;) {
    auto next = cursor.value()->Next();
    if (!next) {
      return Result<std::uint64_t>::Failure(next.error().code,
                                            next.error().message);
    }
    if (!next.value()) break;
    const auto& point = *next.value();
    if (point.timestamp < start || point.timestamp >= end ||
        !ids.contains(point.series_id)) {
      return Result<std::uint64_t>::Failure(ErrorCode::CorruptMetadata,
                                            "query returned an invalid point");
    }
    ++count;
  }
  cursor.value()->Close();
  return Result<std::uint64_t>::Success(count);
}

}  // namespace

int main(int argc, char** argv) {
  Options options;
  if (!Parse(argc, argv, options)) {
    Usage();
    return 2;
  }
  if (options.course_plan) {
    PrintPlan(options);
    return 0;
  }

  std::error_code error;
  if (fs::exists(options.root)) {
    std::cerr << "refusing existing root\n";
    return 2;
  }
  fs::create_directories(options.root, error);
  if (error) return 2;

  auto lease_path = options.root;
  lease_path += ".coordinator.lock";
  const int lease = ::open(lease_path.c_str(), O_RDWR | O_CREAT | O_CLOEXEC, 0644);
  if (lease < 0 || ::flock(lease, LOCK_EX | LOCK_NB) != 0) {
    std::cerr << "coordinator lease unavailable\n";
    return 2;
  }

  Config config{8, 3'600'000};
  auto opened = Engine::Open(options.root, config);
  if (!opened) {
    std::cerr << opened.error().message << '\n';
    return 2;
  }
  auto db = std::move(opened.value());
  struct rusage before{}, after{};
  ::getrusage(RUSAGE_SELF, &before);

  const auto initial =
      RunPhase(*db, options, "initial", 0, options.initial_records, 0);
  if (!initial) {
    std::cerr << "initial phase failed: " << initial.error().message << '\n';
    return 2;
  }
  const auto initial_flush_started = Clock::now();
  if (!db->Flush() || !db->Compact()) {
    std::cerr << "initial flush/compaction failed\n";
    return 2;
  }
  const auto initial_flush_seconds =
      std::chrono::duration<double>(Clock::now() - initial_flush_started).count();

  const auto per_writer_initial = options.initial_records / kProcesses;
  const auto appended = RunPhase(*db, options, "append", per_writer_initial,
                                 options.append_records, options.append_seconds);
  if (!appended) {
    std::cerr << "append phase failed: " << appended.error().message << '\n';
    return 2;
  }
  const auto final_flush_started = Clock::now();
  if (!db->Flush() || !db->Compact()) {
    std::cerr << "final flush/compaction failed\n";
    return 2;
  }
  const auto final_flush_seconds =
      std::chrono::duration<double>(Clock::now() - final_flush_started).count();

  const auto total_records = options.initial_records + options.append_records;
  const auto local_series = options.series / kProcesses;
  const auto per_writer_total = total_records / kProcesses;
  const auto minimum_count = per_writer_total / local_series;
  if (minimum_count < options.points_per_id) {
    std::cerr << "not enough points per id for requested query range\n";
    return 2;
  }
  const auto query_end = static_cast<std::int64_t>(minimum_count + 1);
  const auto query_start = query_end - static_cast<std::int64_t>(options.points_per_id);
  std::set<SeriesId> query_ids;
  for (SeriesId id = 1; id <= options.query_ids; ++id) query_ids.insert(id);

  std::vector<double> query_ms;
  std::uint64_t query_points = 0;
  for (std::size_t repeat = 0; repeat < options.query_repeats; ++repeat) {
    const auto started = Clock::now();
    const auto result = QueryRange(*db, query_ids, query_start, query_end);
    if (!result) {
      std::cerr << "query failed: " << result.error().message << '\n';
      return 2;
    }
    query_ms.push_back(
        std::chrono::duration<double, std::milli>(Clock::now() - started).count());
    query_points = result.value();
  }
  const auto expected_query_points =
      static_cast<std::uint64_t>(options.query_ids) * options.points_per_id;
  if (query_points != expected_query_points) {
    std::cerr << "query expected " << expected_query_points << " points, got "
              << query_points << '\n';
    return 2;
  }

  const auto metrics = db->GetMetrics();
  db.reset();
  const auto reopen_started = Clock::now();
  auto reopened = Engine::Open(options.root, config);
  const auto reopen_ms =
      std::chrono::duration<double, std::milli>(Clock::now() - reopen_started).count();
  if (!reopened) {
    std::cerr << "reopen failed: " << reopened.error().message << '\n';
    return 2;
  }
  const auto recovered = QueryRange(*reopened.value(), query_ids, query_start, query_end);
  if (!recovered || recovered.value() != expected_query_points) {
    std::cerr << "recovery query failed\n";
    return 2;
  }
  reopened.value().reset();
  ::getrusage(RUSAGE_SELF, &after);
  ::flock(lease, LOCK_UN);
  ::close(lease);

  const auto initial_total_seconds = initial.value().seconds + initial_flush_seconds;
  const auto append_total_seconds = appended.value().seconds + final_flush_seconds;
  std::cout << std::fixed << std::setprecision(4)
            << "{\"benchmark\":\"course-1203\",\"processes\":4"
            << ",\"engine_owners\":1,\"atomic_unit\":\"barrier_write_batch\""
            << ",\"series\":" << options.series
            << ",\"producer_batch_points\":" << options.batch
            << ",\"initial_records\":" << initial.value().points
            << ",\"initial_atomic_batches\":" << initial.value().atomic_batches
            << ",\"initial_write_seconds\":" << initial.value().seconds
            << ",\"initial_flush_compact_seconds\":" << initial_flush_seconds
            << ",\"initial_total_seconds\":" << initial_total_seconds
            << ",\"initial_points_per_second\":"
            << (initial_total_seconds == 0 ? 0 : initial.value().points / initial_total_seconds)
            << ",\"append_records\":" << appended.value().points
            << ",\"append_atomic_batches\":" << appended.value().atomic_batches
            << ",\"append_target_seconds\":" << options.append_seconds
            << ",\"append_write_seconds\":" << appended.value().seconds
            << ",\"final_flush_compact_seconds\":" << final_flush_seconds
            << ",\"append_total_seconds\":" << append_total_seconds
            << ",\"append_points_per_second\":"
            << (append_total_seconds == 0 ? 0 : appended.value().points / append_total_seconds)
            << ",\"query_ids\":" << options.query_ids
            << ",\"points_per_id\":" << options.points_per_id
            << ",\"query_points\":" << query_points
            << ",\"query_repeats\":" << options.query_repeats
            << ",\"query_p50_ms\":" << Percentile(query_ms, 0.50)
            << ",\"query_p95_ms\":" << Percentile(query_ms, 0.95)
            << ",\"query_p99_ms\":" << Percentile(query_ms, 0.99)
            << ",\"recovery_open_ms\":" << reopen_ms
            << ",\"peak_rss_kib\":" << after.ru_maxrss
            << ",\"disk_bytes\":" << DiskBytes(options.root)
            << ",\"group_commits\":" << metrics.group_commits
            << ",\"grouped_write_requests\":" << metrics.grouped_write_requests
            << ",\"commit_fsync_count\":" << metrics.commit_fsync_count
            << ",\"coordinator_wait_ns\":" << metrics.coordinator_wait_ns
            << ",\"write_prepare_wall_ns\":" << metrics.write_prepare_wall_ns
            << ",\"write_commit_wall_ns\":" << metrics.write_commit_wall_ns
            << ",\"write_apply_publish_ns\":" << metrics.write_apply_publish_ns
            << ",\"correctness\":true}" << '\n';
  return 0;
}
