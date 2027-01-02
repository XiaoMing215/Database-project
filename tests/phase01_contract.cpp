#include <tsdb/engine.h>

#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <limits>
#include <set>
#include <string>
#include <vector>

#include "reference_model.h"

namespace fs = std::filesystem;
using namespace tsdb;

#define CHECK(condition) do { if (!(condition)) { \
  std::cerr << __FILE__ << ':' << __LINE__ << ": check failed: " #condition << '\n'; \
  std::exit(1); }} while (false)

class TempDirectory {
 public:
  TempDirectory() {
    char pattern[] = "/tmp/tsdb-phase01-XXXXXX";
    auto* result = ::mkdtemp(pattern);
    CHECK(result != nullptr);
    path_ = result;
  }
  ~TempDirectory() { std::error_code ec; fs::remove_all(path_, ec); }
  const fs::path& path() const { return path_; }
 private:
  fs::path path_;
};

template <typename T>
void CheckError(const Result<T>& result, ErrorCode code) {
  CHECK(!result.ok());
  CHECK(result.error().code == code);
  CHECK(!result.error().message.empty());
}

void TestTypesAndRouting() {
  static_assert(sizeof(CommitVersion) == 8);
  static_assert(sizeof(DataPoint::series_id) == 8);
  static_assert(sizeof(DataPoint::timestamp) == 8);
  static_assert(sizeof(DataPoint::value) == 8);
  CHECK(HashSeriesId(0) == UINT64_C(16294208416658607535));
  CHECK(HashSeriesId(1) == UINT64_C(10451216379200822465));
  CHECK(HashSeriesId(1001) == UINT64_C(5998232818650842836));
  CHECK(HashSeriesId(std::numeric_limits<std::uint64_t>::max()) == UINT64_C(16490336266968443936));
  CHECK(ShardForSeries(0, {}) == 7);
  CHECK(ShardForSeries(1001, {}) == 4);
  CHECK(ShardForSeries(1001, Config{1, 1}) == 0);
  CheckError(ValidateConfig(Config{0, 100}), ErrorCode::InvalidArgument);
  CheckError(ValidateConfig(Config{8, 0}), ErrorCode::InvalidArgument);
  CheckError(ValidateConfig(Config{8, -1}), ErrorCode::InvalidArgument);
  CheckError(ValidateConfig(Config{8, 1, 0}), ErrorCode::InvalidArgument);
  Config invalid_decode;
  invalid_decode.query_decode_bytes=8191;
  CheckError(ValidateConfig(invalid_decode), ErrorCode::InvalidArgument);
  Config invalid_maintenance;
  invalid_maintenance.maintenance_point_bytes = sizeof(DataPoint) - 1;
  CheckError(ValidateConfig(invalid_maintenance), ErrorCode::InvalidArgument);
  Config invalid_memory;
  invalid_memory.memtable_soft_bytes=0;
  CheckError(ValidateConfig(invalid_memory), ErrorCode::InvalidArgument);
  invalid_memory.memtable_soft_bytes=32*1024;
  invalid_memory.memtable_hard_bytes=16*1024;
  CheckError(ValidateConfig(invalid_memory), ErrorCode::InvalidArgument);
  Config invalid_group;
  invalid_group.write_group_max=invalid_group.write_queue_limit+1;
  CheckError(ValidateConfig(invalid_group), ErrorCode::InvalidArgument);
  invalid_group={};invalid_group.shard_worker_threads=5;
  CheckError(ValidateConfig(invalid_group), ErrorCode::InvalidArgument);
  Config invalid_queries;invalid_queries.query_concurrency_limit=0;
  CheckError(ValidateConfig(invalid_queries), ErrorCode::InvalidArgument);
}

void TestCreateReopenAndCorruption() {
  TempDirectory root;
  const auto db = root.path() / "db";
  Config config{4, 60'000};
  auto created = Engine::Open(db, config);
  CHECK(created.ok());
  CHECK(created.value()->config().shard_count == 4);
  CHECK(created.value()->config().window_ms == 60'000);
  CHECK(fs::is_regular_file(db / "META"));
  auto original_size = fs::file_size(db / "META");
  created.value().reset();
  CHECK(Engine::Open(db, config).ok());
  CheckError(Engine::Open(db, Config{8, 60'000}), ErrorCode::ConfigurationMismatch);
  CheckError(Engine::Open(db, Config{4, 3'600'000}), ErrorCode::ConfigurationMismatch);
  CHECK(fs::file_size(db / "META") == original_size);
  {
    std::ofstream file(db / "META", std::ios::binary | std::ios::trunc);
    file << "TSDBMETA 1 1 4 60000 0\n";
  }
  CheckError(Engine::Open(db, config), ErrorCode::CorruptMetadata);
  {
    std::ofstream file(db / "META", std::ios::binary | std::ios::trunc);
    file << "TSDBMETA 9 1 4 60000 0\n";
  }
  CheckError(Engine::Open(db, config), ErrorCode::CorruptMetadata);
  {
    std::ofstream file(db / "META", std::ios::binary | std::ios::trunc);
    file << std::string(300, 'x');
  }
  CheckError(Engine::Open(db, config), ErrorCode::CorruptMetadata);
  {
    std::ofstream file(db / "META", std::ios::binary | std::ios::trunc);
    file << "TSDBMETA 1 1 4";
  }
  CheckError(Engine::Open(db, config), ErrorCode::CorruptMetadata);
  fs::remove(db / "META");
  std::ofstream(db / "unknown") << "data";
  CheckError(Engine::Open(db, config), ErrorCode::CorruptMetadata);
  CHECK(!fs::exists(db / "META"));
  CheckError(Engine::Open(root.path() / "missing", Config{0, 1}), ErrorCode::InvalidArgument);
  CHECK(!fs::exists(root.path() / "missing"));
  CheckError(Engine::Open({}), ErrorCode::InvalidArgument);
  std::ofstream(root.path() / "file") << "data";
  CheckError(Engine::Open(root.path() / "file"), ErrorCode::PersistenceError);
}

void TestExplicitPhaseBoundary() {
  TempDirectory root;
  auto opened = Engine::Open(root.path() / "db");
  CHECK(opened.ok());
  auto& engine = *opened.value();
  const DataPoint point{7, 10, 1.5};
  CHECK(engine.Put(point).ok());
  std::vector<DataPoint> points{point};
  CheckError(engine.WriteBatch(points), ErrorCode::TimestampNotIncreasing);
  CheckError(engine.WriteBatch({}), ErrorCode::InvalidArgument);
  CheckError(engine.Scan({7}, 10, 9), ErrorCode::InvalidArgument);
  auto empty_scan=engine.Scan({7}, 10, 10);CHECK(empty_scan);
  CHECK(!empty_scan.value()->Next().value());
  auto scan=engine.Scan({7}, 10, 11);CHECK(scan);
  CHECK(scan.value()->Next().value()->timestamp==10);
  CheckError(engine.Aggregate({7}, 10, 9, 1, AggregateOperation::Count), ErrorCode::InvalidArgument);
  CheckError(engine.Aggregate({7}, 10, 11, 0, AggregateOperation::Count), ErrorCode::InvalidArgument);
  CheckError(engine.Aggregate({7}, 10, 11, -1, AggregateOperation::Count), ErrorCode::InvalidArgument);
  CheckError(engine.Aggregate({7}, 10, 11, 1, static_cast<AggregateOperation>(99)), ErrorCode::InvalidArgument);
  auto empty_aggregate=engine.Aggregate({7}, 10, 10, 1, AggregateOperation::Count);
  CHECK(empty_aggregate);CHECK(!empty_aggregate.value()->Next().value());
  CHECK(engine.ExpireBefore(std::numeric_limits<std::int64_t>::min()).value()==0);
  CHECK(fs::directory_iterator(root.path() / "db") != fs::directory_iterator{});
  CHECK(fs::file_size(root.path() / "db" / "META") > 0);
}

void TestReferenceModel() {
  ReferenceModel model;
  CHECK(model.cutoff() == std::numeric_limits<std::int64_t>::min());
  CHECK(model.version() == 0);
  CHECK(model.ExpireBefore(model.cutoff()).value() == 0);
  CHECK(model.version() == 0);
  std::vector<DataPoint> valid{{1, 10, 2}, {2, 10, 5}, {1, 20, 4}};
  CHECK(model.WriteBatch(valid).value() == 1);
  std::vector<DataPoint> invalid{{3, 15, 7}, {1, 19, 9}};
  CheckError(model.WriteBatch(invalid), ErrorCode::TimestampNotIncreasing);
  CHECK(model.version() == 1);
  CHECK(model.Scan({1, 2, 3}, 10, 21).value().size() == 3);
  std::vector<DataPoint> interleaved{{1, 21, 1}, {2, 11, 1}, {1, 21, 2}};
  CheckError(model.WriteBatch(interleaved), ErrorCode::TimestampNotIncreasing);
  CHECK(model.version() == 1);
  CHECK(model.Scan({1, 2}, 0, 30).value().size() == 3);
  CHECK(model.Scan({1}, 10, 10).value().empty());
  CheckError(model.Scan({1}, 11, 10), ErrorCode::InvalidArgument);
  CHECK(model.ExpireBefore(20).value() == 2);
  CHECK(model.ExpireBefore(20).value() == 2);
  CHECK(model.version() == 2);
  CheckError(model.ExpireBefore(19), ErrorCode::CutoffRegression);
  CheckError(model.Put({4, 19, 1}), ErrorCode::BelowExpireCutoff);
  CHECK(model.Scan({1, 2}, 0, 30).value().size() == 1);
  auto count = model.Aggregate({1, 2}, 0, 25, 10, AggregateOperation::Count);
  CHECK(count.ok() && count.value().size() == 1);
  CHECK(count.value()[0].bucket_start == 20);
  CHECK(count.value()[0].bucket_end == 25);
  CHECK(std::get<std::uint64_t>(count.value()[0].result) == 1);
  auto avg = model.Aggregate({1}, 0, 25, 10, AggregateOperation::Avg);
  CHECK(avg.ok() && std::get<double>(avg.value()[0].result) == 4.0);
  CheckError(model.Aggregate({1}, 0, 25, 0, AggregateOperation::Count), ErrorCode::InvalidArgument);
}

int main() {
  TestTypesAndRouting();
  TestCreateReopenAndCorruption();
  TestExplicitPhaseBoundary();
  TestReferenceModel();
  std::cout << "phase01_contract: all checks passed\n";
}
