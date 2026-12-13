#include <sys/mman.h>
#include <unistd.h>

#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <iostream>
#include <string>

#include "tsdb/engine.h"

namespace {

void check(bool condition, const std::string& message) {
  if (!condition) {
    std::cerr << "B04A failure: " << message << "\n";
    std::exit(1);
  }
}

void check_points(tsdb::Engine& engine, std::uint64_t series_id,
                  std::size_t expected_count) {
  auto scan = engine.Scan({series_id}, 0, 1000);
  check(scan.ok(), "scan failed: " + scan.status().message);
  std::size_t count = 0;
  for (;;) {
    auto next = scan.value()->Next();
    check(next.ok(), "scan next failed: " + next.status().message);
    if (!next.value().has_value()) break;
    ++count;
  }
  scan.value()->Close();
  check(count == expected_count, "unexpected visible point count");
}

void run_budget_case(const std::filesystem::path& root, std::size_t memory_limit) {
  const auto data_dir = root / ("budget-" + std::to_string(memory_limit));
  tsdb::EngineOptions options;
  options.data_dir = data_dir.string();
  options.memory_limit_bytes = memory_limit;
  options.cpu_limit_cores = 4;
  options.sync_writes = true;

  auto opened = tsdb::OpenEngine(options);
  check(opened.ok(), "OpenEngine failed: " + opened.status().message);
  auto& engine = *opened.value();

  const std::uint64_t series_id = 42;
  const tsdb::DataPoint history[] = {
      {series_id, 100, 1.0},
      {series_id, 200, 2.0},
  };
  auto history_result = engine.WriteBatch(tsdb::DataPointSpan(history, 2));
  check(history_result.ok(), "history write failed: " + history_result.status().message);

  const auto hard_bytes = memory_limit / 2;
  const auto points = hard_bytes / sizeof(tsdb::DataPoint) + 1;
  check(points > 0, "invalid oversized point count");
  check(points <= (static_cast<std::size_t>(-1) / sizeof(tsdb::DataPoint)),
        "oversized mapping length overflow");
  const auto length = points * sizeof(tsdb::DataPoint);
  void* mapping = ::mmap(nullptr, length, PROT_READ, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
  check(mapping != MAP_FAILED, "read-only anonymous mmap failed");

  const auto oversized = engine.WriteBatch(
      tsdb::DataPointSpan(static_cast<const tsdb::DataPoint*>(mapping), points));
  check(::munmap(mapping, length) == 0, "munmap failed");
  check(!oversized.ok(), "oversized batch unexpectedly succeeded");
  check(oversized.status().code == tsdb::ErrorCode::kResourceExhausted,
        "oversized batch did not return resource exhausted");
  check(oversized.status().message.find("复制前拒绝") != std::string::npos,
        "oversized batch was not rejected before copying");

  check_points(engine, series_id, 2);
  const tsdb::DataPoint followup{series_id, 300, 3.0};
  auto followup_result = engine.Put(followup);
  check(followup_result.ok(), "follow-up write failed: " + followup_result.status().message);
  check_points(engine, series_id, 3);
  check(engine.Close().ok(), "close failed");

  auto reopened = tsdb::OpenEngine(options);
  check(reopened.ok(), "reopen failed: " + reopened.status().message);
  check_points(*reopened.value(), series_id, 3);
  check(reopened.value()->Close().ok(), "reopened close failed");
}

}  // namespace

int main(int argc, char** argv) {
  check(argc == 2, "usage: B04A <temporary-directory>");
  const std::filesystem::path root(argv[1]);
  std::filesystem::create_directories(root);
  run_budget_case(root, 64ULL * 1024 * 1024);
  run_budget_case(root, 128ULL * 1024 * 1024);
  std::cout << "B04A passed\n";
  return 0;
}
