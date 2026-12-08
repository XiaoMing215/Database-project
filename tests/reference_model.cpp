#include "reference_model.h"

#include <algorithm>
#include <bit>
#include <tuple>

using tsdb::AggregateOperation;
using tsdb::AggregateResult;
using tsdb::CommitVersion;
using tsdb::DataPoint;
using tsdb::ErrorCode;
using tsdb::Result;
using tsdb::SeriesId;

Result<CommitVersion> ReferenceModel::Put(DataPoint point) {
  return WriteBatch(std::span<const DataPoint>(&point, 1));
}

Result<CommitVersion> ReferenceModel::WriteBatch(std::span<const DataPoint> points) {
  if (points.empty()) {
    return Result<CommitVersion>::Failure(ErrorCode::InvalidArgument, "empty batch");
  }
  std::map<SeriesId, std::int64_t> candidate;
  for (const auto& point : points) {
    if (point.timestamp < cutoff_) {
      return Result<CommitVersion>::Failure(ErrorCode::BelowExpireCutoff, "point below cutoff");
    }
    auto previous = candidate.find(point.series_id);
    if (previous != candidate.end()) {
      if (point.timestamp <= previous->second) {
        return Result<CommitVersion>::Failure(ErrorCode::TimestampNotIncreasing, "batch time order");
      }
    } else {
      auto existing = series_.find(point.series_id);
      if (existing != series_.end() && !existing->second.empty() &&
          point.timestamp <= existing->second.back().timestamp) {
        return Result<CommitVersion>::Failure(ErrorCode::TimestampNotIncreasing, "stored time order");
      }
    }
    candidate[point.series_id] = point.timestamp;
  }
  for (const auto& point : points) series_[point.series_id].push_back(point);
  return Result<CommitVersion>::Success(++version_);
}

Result<CommitVersion> ReferenceModel::ExpireBefore(std::int64_t cutoff) {
  if (cutoff < cutoff_) {
    return Result<CommitVersion>::Failure(ErrorCode::CutoffRegression, "cutoff regressed");
  }
  if (cutoff == cutoff_) return Result<CommitVersion>::Success(cutoff_version_);
  cutoff_ = cutoff;
  cutoff_version_ = ++version_;
  return Result<CommitVersion>::Success(cutoff_version_);
}

Result<std::vector<DataPoint>> ReferenceModel::Scan(const std::set<SeriesId>& ids,
                                                    std::int64_t start, std::int64_t end) const {
  if (start > end) {
    return Result<std::vector<DataPoint>>::Failure(ErrorCode::InvalidArgument, "invalid range");
  }
  std::vector<DataPoint> output;
  for (auto id : ids) {
    auto found = series_.find(id);
    if (found == series_.end()) continue;
    for (const auto& point : found->second) {
      if (point.timestamp >= start && point.timestamp < end && point.timestamp >= cutoff_)
        output.push_back(point);
    }
  }
  std::sort(output.begin(), output.end(), [](const auto& a, const auto& b) {
    return std::tie(a.timestamp, a.series_id) < std::tie(b.timestamp, b.series_id);
  });
  return Result<std::vector<DataPoint>>::Success(std::move(output));
}

Result<std::vector<AggregateResult>> ReferenceModel::Aggregate(
    const std::set<SeriesId>& ids, std::int64_t start, std::int64_t end,
    std::int64_t window_ms, AggregateOperation operation) const {
  if (start > end || window_ms <= 0 || operation < AggregateOperation::Count ||
      operation > AggregateOperation::Avg) {
    return Result<std::vector<AggregateResult>>::Failure(ErrorCode::InvalidArgument, "invalid aggregate argument");
  }
  struct Bucket { std::uint64_t count = 0; double sum = 0, min = 0, max = 0; };
  std::map<std::pair<std::int64_t, SeriesId>, Bucket> buckets;
  auto scan = Scan(ids, start, end);
  for (const auto& point : scan.value()) {
    auto offset = static_cast<std::uint64_t>(point.timestamp) - static_cast<std::uint64_t>(start);
    auto index = offset / static_cast<std::uint64_t>(window_ms);
    auto bucket_bits = static_cast<std::uint64_t>(start) + index * static_cast<std::uint64_t>(window_ms);
    auto bucket_start = std::bit_cast<std::int64_t>(bucket_bits);
    auto& bucket = buckets[{bucket_start, point.series_id}];
    if (bucket.count++ == 0) bucket.min = bucket.max = point.value;
    bucket.sum += point.value;
    bucket.min = std::min(bucket.min, point.value);
    bucket.max = std::max(bucket.max, point.value);
  }
  std::vector<AggregateResult> output;
  for (const auto& [key, bucket] : buckets) {
    auto remaining = static_cast<std::uint64_t>(end) - static_cast<std::uint64_t>(key.first);
    auto bucket_end = remaining <= static_cast<std::uint64_t>(window_ms)
        ? end : std::bit_cast<std::int64_t>(static_cast<std::uint64_t>(key.first) +
                                             static_cast<std::uint64_t>(window_ms));
    AggregateResult result{key.second, key.first, bucket_end, bucket.count};
    switch (operation) {
      case AggregateOperation::Count: break;
      case AggregateOperation::Sum: result.result = bucket.sum; break;
      case AggregateOperation::Min: result.result = bucket.min; break;
      case AggregateOperation::Max: result.result = bucket.max; break;
      case AggregateOperation::Avg: result.result = bucket.sum / static_cast<double>(bucket.count); break;
    }
    output.push_back(result);
  }
  return Result<std::vector<AggregateResult>>::Success(std::move(output));
}
