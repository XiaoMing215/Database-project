#include "adapter.hpp"

#include <new>
#include <chrono>
#include <optional>

namespace teacher_adapter {

tsdb::Result<tsdb::CommitVersion> Adapter::Put(const tsdb::DataPoint& point) {
  return WriteBatch(tsdb::DataPointSpan(&point, 1));
}

tsdb::Result<tsdb::CommitVersion> Adapter::WriteBatch(tsdb::DataPointSpan points) {
  if (points.empty()) return tsdb::Result<tsdb::CommitVersion>::Error(
      tsdb::ErrorCode::kInvalidArgument, "empty batch");
  try {
    auto engine = acquire();
    if (!engine) return closed_result<tsdb::CommitVersion>();
    if (writes_stopped()) return tsdb::Result<tsdb::CommitVersion>::Error(
        tsdb::ErrorCode::kInternalError, "writes stopped after uncertain persistence outcome");
    const auto max_points_before_copy =
        engine->config().memtable_hard_bytes / sizeof(gp7_native::DataPoint);
    // AcquireFor also returns nullopt on permanent oversize. Only retry
    // temporary contention, otherwise a request can spin until Close().
    if (points.size() > max_points_before_copy ||
        points.size() > write_budget_.limit_bytes() / sizeof(tsdb::DataPoint)) {
      return tsdb::Result<tsdb::CommitVersion>::Error(
          tsdb::ErrorCode::kResourceExhausted,
          "复制前拒绝超预算批次");
    }
    std::optional<tsdb::internal::WriteBudget::Lease> lease;
    for (;;) {
      lease = write_budget_.AcquireFor(points.size(), sizeof(tsdb::DataPoint), std::chrono::milliseconds(10));
      if (lease) break;
      if (!acquire()) return closed_result<tsdb::CommitVersion>();
    }
    std::vector<gp7_native::DataPoint> native;
    native.reserve(points.size());
    for (const auto& point : points) {
      native.push_back(gp7_native::DataPoint{point.series_id, point.timestamp, point.value});
    }
    auto result = engine->WriteBatch(std::span<const gp7_native::DataPoint>(native.data(), native.size()));
    if (!result) {
      if (is_uncertain(result.error().code)) stop_writes();
      return failure<tsdb::CommitVersion>(result.error());
    }
    return tsdb::Result<tsdb::CommitVersion>::Ok(result.value());
  } catch (const std::bad_alloc&) {
    return tsdb::Result<tsdb::CommitVersion>::Error(tsdb::ErrorCode::kResourceExhausted,
                                                     "write batch exhausted memory");
  } catch (const std::exception& error) {
    return tsdb::Result<tsdb::CommitVersion>::Error(tsdb::ErrorCode::kInternalError,
                                                     error.what());
  }
}

tsdb::Result<tsdb::CommitVersion> Adapter::ExpireBefore(std::int64_t cutoff) {
  try {
    auto engine = acquire();
    if (!engine) return closed_result<tsdb::CommitVersion>();
    if (writes_stopped()) return tsdb::Result<tsdb::CommitVersion>::Error(
        tsdb::ErrorCode::kInternalError, "writes stopped after uncertain persistence outcome");
    auto result = engine->ExpireBefore(cutoff);
    if (!result) {
      if (is_uncertain(result.error().code)) stop_writes();
      return failure<tsdb::CommitVersion>(result.error());
    }
    return tsdb::Result<tsdb::CommitVersion>::Ok(result.value());
  } catch (const std::bad_alloc&) {
    return tsdb::Result<tsdb::CommitVersion>::Error(tsdb::ErrorCode::kResourceExhausted,
                                                     "expire exhausted memory");
  } catch (const std::exception& error) {
    return tsdb::Result<tsdb::CommitVersion>::Error(tsdb::ErrorCode::kInternalError,
                                                     error.what());
  }
}

}  // namespace teacher_adapter

