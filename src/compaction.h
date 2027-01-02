#pragma once
#include <vector>
#include "segment.h"

namespace tsdb::internal {
struct CompactionTask {
  std::uint32_t shard;
  std::int64_t window;
  std::vector<SegmentInfo> inputs;
  std::int64_t cutoff;
  bool full_expire;
};
std::vector<CompactionTask> PlanCompactions(const std::filesystem::path& root,
                                            const std::vector<SegmentInfo>& segments,
                                            std::int64_t cutoff,Config config);
Result<std::vector<SegmentInfo>> RunCompaction(const std::filesystem::path& root,
    Config config,const CompactionTask& task,CommitVersion generation,
    std::uint64_t input_bytes);
} // namespace tsdb::internal
