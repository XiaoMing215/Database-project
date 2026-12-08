#pragma once
#include <filesystem>
#include <limits>
#include <vector>
#include "segment.h"

namespace tsdb::internal {
struct Checkpoint {
  CommitVersion generation=0;
  CommitVersion version=0;
  std::uint64_t log_generation=0;
  std::uint64_t commit_offset=0;
  std::vector<std::uint64_t> shard_offsets;
  std::int64_t cutoff=std::numeric_limits<std::int64_t>::min();
  CommitVersion cutoff_version=0;
  std::vector<std::pair<SeriesId,std::int64_t>> highwater;
};
Result<Checkpoint> ReadCheckpoint(const std::filesystem::path& root, std::uint32_t shard_count);
Result<CommitVersion> PublishManifest(const std::filesystem::path& root,
                                      CommitVersion generation,
                                      const std::vector<SegmentInfo>& segments);
Result<std::vector<SegmentInfo>> ReadManifest(const std::filesystem::path& root,
                                              CommitVersion generation);
Result<CommitVersion> PublishCheckpoint(const std::filesystem::path& root,
                                        const Checkpoint& checkpoint);
} // namespace tsdb::internal
