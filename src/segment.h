#pragma once
#include <filesystem>
#include <functional>
#include <limits>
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
};
struct SegmentSummary {
  std::uint64_t count=0;
  std::int64_t min_timestamp=std::numeric_limits<std::int64_t>::max();
};
Result<SegmentInfo> WriteSegment(const std::filesystem::path& root, Config config,
                                 std::uint32_t shard, std::int64_t window,
                                 CommitVersion generation, std::vector<DataPoint> points);
Result<std::vector<DataPoint>> ReadSegment(const std::filesystem::path& root,
                                           const SegmentInfo& info);
Result<SegmentSummary> ScanSegment(const std::filesystem::path& root,const SegmentInfo& info,
                                  const std::function<bool(const DataPoint&)>& visit);
Result<SegmentSummary> ValidateSegment(const std::filesystem::path& root,const SegmentInfo& info);
} // namespace tsdb::internal
