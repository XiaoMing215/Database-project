#pragma once
#include <filesystem>
#include <functional>
#include <limits>
#include <optional>
#include <vector>
#include "tsdb/config.h"
#include "tsdb/types.h"

namespace tsdb::internal {
std::int64_t WindowId(std::int64_t timestamp, std::int64_t window_ms) noexcept;
struct SegmentInfo {
  std::filesystem::path relative_path;
  std::uint32_t shard;
  std::int64_t window;
  CommitVersion generation;
  // Rebuilt from the Segment at open; not serialized in Manifest v1.
  std::int64_t min_timestamp=std::numeric_limits<std::int64_t>::max();
  std::int64_t max_timestamp=std::numeric_limits<std::int64_t>::min();
};
struct SegmentSummary {
  std::uint64_t count=0;
  std::int64_t min_timestamp=std::numeric_limits<std::int64_t>::max();
  std::int64_t max_timestamp=std::numeric_limits<std::int64_t>::min();
};
Result<SegmentInfo> WriteSegment(const std::filesystem::path& root, Config config,
                                 std::uint32_t shard, std::int64_t window,
                                 CommitVersion generation, std::vector<DataPoint> points,
                                 std::size_t part = 0);

// One writer per (shard, window, generation). Parts become visible together
// through the caller's single Manifest and checkpoint publication.
class SegmentWriter {
 public:
  SegmentWriter(const std::filesystem::path& root, Config config,
                std::uint32_t shard, std::int64_t window, CommitVersion generation,
                std::uint64_t point_hint);
  bool Append(const DataPoint& point) {
    if (points_.size() == limit_ && !Emit()) return false;
    if (points_.empty()) points_.reserve(reserve_);
    points_.push_back(point);
    return true;
  }
  const std::optional<Error>& error() const { return error_; }
  Result<std::vector<SegmentInfo>> Finish();
 private:
  bool Emit();
  const std::filesystem::path& root_;
  Config config_;
  std::uint32_t shard_;
  std::int64_t window_;
  CommitVersion generation_;
  std::size_t limit_, reserve_;
  std::vector<DataPoint> points_;
  std::vector<SegmentInfo> parts_;
  std::optional<Error> error_;
};
Result<std::vector<DataPoint>> ReadSegment(const std::filesystem::path& root,
                                           const SegmentInfo& info);
Result<SegmentSummary> ScanSegment(const std::filesystem::path& root,const SegmentInfo& info,
                                  const std::function<bool(const DataPoint&)>& visit);
Result<SegmentSummary> ValidateSegment(const std::filesystem::path& root,const SegmentInfo& info);
} // namespace tsdb::internal
