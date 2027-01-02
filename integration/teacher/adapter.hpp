#pragma once

#include <atomic>
#include <algorithm>
#include <cstdint>
#include <exception>
#include <stdexcept>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <vector>

#include <tsdb/engine.h>
#include <tsdb/write_budget.h>
#include "native.hpp"

namespace teacher_adapter {

using NativeEngine = gp7_native::Engine;

inline tsdb::ErrorCode map_error(gp7_native::ErrorCode code) noexcept {
  using N = gp7_native::ErrorCode;
  switch (code) {
    case N::InvalidArgument: return tsdb::ErrorCode::kInvalidArgument;
    case N::TimestampNotIncreasing: return tsdb::ErrorCode::kOutOfOrderTimestamp;
    case N::BelowExpireCutoff: return tsdb::ErrorCode::kExpiredTimestamp;
    case N::CutoffRegression: return tsdb::ErrorCode::kExpireBoundaryRegressed;
    case N::ResourceExhausted: return tsdb::ErrorCode::kResourceExhausted;
    case N::PersistenceError: return tsdb::ErrorCode::kIoError;
    case N::CorruptMetadata:
    case N::CorruptLog: return tsdb::ErrorCode::kCorruption;
    case N::ConfigurationMismatch: return tsdb::ErrorCode::kInvalidArgument;
    case N::OutcomeUnknown:
    case N::Fatal:
    case N::NotImplemented: return tsdb::ErrorCode::kInternalError;
  }
  return tsdb::ErrorCode::kInternalError;
}

template <typename T>
tsdb::Result<T> failure(const gp7_native::Error& error) {
  return tsdb::Result<T>::Error(map_error(error.code), error.message);
}

inline tsdb::Status failure_status(const gp7_native::Error& error) {
  return tsdb::Status::Error(map_error(error.code), error.message);
}

inline bool is_uncertain(gp7_native::ErrorCode code) noexcept {
  return code == gp7_native::ErrorCode::OutcomeUnknown ||
         code == gp7_native::ErrorCode::Fatal;
}

inline tsdb::Status caught_status(const char* operation, const std::exception& error) {
  return tsdb::Status::Error(tsdb::ErrorCode::kInternalError,
                             std::string(operation) + ": " + error.what());
}

inline gp7_native::Config make_config(const tsdb::EngineOptions& options) {
  if (options.cpu_limit_cores == 0 || !options.sync_writes ||
      options.memory_limit_bytes < 16ULL * 1024 * 1024) {
    throw std::invalid_argument("resource budget cannot satisfy synchronous engine requirements");
  }
  gp7_native::Config config;
  config.shard_worker_threads = std::min<std::uint32_t>(4, options.cpu_limit_cores);
  const auto budget = options.memory_limit_bytes;
  // Partition the caller's budget. At 512 MiB the two independent write
  // copies each get 64 MiB, active blocks get 128, query sources and decoders 64,
  // maintenance points 24. Leave room for the cache, log and file encoders,
  // pinned blocks and allocator overhead. These are not process RSS limits.
  constexpr std::uint64_t MiB = 1024 * 1024;
  config.write_inflight_bytes = std::min(64 * MiB, budget / 8);
  config.memtable_soft_bytes = std::min(64 * MiB, budget / 8);
  config.memtable_hard_bytes = std::min(128 * MiB, budget / 4);
  config.query_source_bytes = std::min(16 * MiB, budget / 32);
  config.query_total_source_bytes = std::min(64 * MiB, budget / 8);
  config.maintenance_point_bytes = std::min(24 * MiB, budget / 16);
  config.compaction_max_input_bytes = std::min(16 * MiB, budget / 32);
  return config;
}

class Adapter final : public tsdb::Engine {
 public:
  explicit Adapter(std::shared_ptr<NativeEngine> engine)
      : engine_(std::move(engine)), write_budget_(engine_ ? engine_->config().write_inflight_bytes : 0) {}
  ~Adapter() override { (void)Close(); }

  tsdb::Result<tsdb::CommitVersion> Put(const tsdb::DataPoint& point) override;
  tsdb::Result<tsdb::CommitVersion> WriteBatch(tsdb::DataPointSpan points) override;
  tsdb::Result<std::unique_ptr<tsdb::Cursor<tsdb::DataPoint>>> Scan(
      const std::set<std::uint64_t>& series_ids, std::int64_t start,
      std::int64_t end) override;
  tsdb::Result<std::unique_ptr<tsdb::Cursor<tsdb::AggregateResult>>> Aggregate(
      const std::set<std::uint64_t>& series_ids, std::int64_t start,
      std::int64_t end, std::int64_t window_ms, tsdb::AggregateOp op) override;
  tsdb::Result<tsdb::CommitVersion> ExpireBefore(std::int64_t cutoff) override;
  tsdb::Status Close() override;

  std::shared_ptr<NativeEngine> acquire() const noexcept;
  bool writes_stopped() const noexcept;
  void stop_writes() noexcept;

 private:
  mutable std::mutex mutex_;
  std::shared_ptr<NativeEngine> engine_;
  tsdb::internal::WriteBudget write_budget_;
  bool closed_ = false;
  bool writes_stopped_ = false;
};

template <typename T>
tsdb::Result<T> closed_result() {
  return tsdb::Result<T>::Error(tsdb::ErrorCode::kClosed, "engine is closed");
}

}  // namespace teacher_adapter

