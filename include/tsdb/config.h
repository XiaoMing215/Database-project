#pragma once

#include <cstdint>
#include "tsdb/result.h"
#include "tsdb/types.h"

namespace tsdb {

// These identifiers are stored in META. Changing the algorithm requires a new ID.
inline constexpr std::uint32_t kMetadataFormatVersion = 1;
inline constexpr std::uint32_t kHashAlgorithmSplitMix64V1 = 1;
inline constexpr std::int64_t kDefaultWindowMs = 3'600'000;

struct Config {
  std::uint32_t shard_count = 8;
  std::int64_t window_ms = kDefaultWindowMs;
  // Runtime resource limit; unlike shard_count/window_ms it is not stored in META.
  std::uint32_t maintenance_queue_limit = 8;
  // Runtime write batching and fixed shard worker pool; not stored in META.
  std::uint32_t write_queue_limit = 1024;
  std::uint32_t write_group_max = 64;
  std::uint32_t write_group_wait_us = 200;
  std::uint32_t shard_worker_threads = 4;
  std::uint64_t write_inflight_bytes = 64 * 1024 * 1024;
  // Runtime limits for active MemTable blocks, not a process RSS limit.
  std::uint64_t memtable_soft_bytes = 64 * 1024 * 1024;
  std::uint64_t memtable_hard_bytes = 128 * 1024 * 1024;
  // Runtime limits for Segment references held by one query Cursor.
  // Optional caller cap; the source-byte budget remains the default bound.
  std::uint32_t query_file_limit = UINT32_MAX;
  std::uint64_t query_source_bytes = 4 * 1024 * 1024;
  // Shared by live query metadata and simultaneous paged decode slots.
  std::uint64_t query_total_source_bytes = 64 * 1024 * 1024;
  // Maximum number of live Scan/Aggregate cursors. Additional callers wait.
  std::uint32_t query_concurrency_limit = 16;
  std::uint32_t compaction_trigger_segments = 4;
  // Input cap for ordinary size-tiered merges. A partial expiry reads the
  // whole window, still subject to maintenance_point_bytes per output.
  std::uint64_t compaction_max_input_bytes = 32 * 1024 * 1024;
  // Physical prefix reclamation retains log offsets for checkpoint recovery.
  // Deprecated compatibility option; log generations now rotate at every effective Flush.
  std::uint64_t log_reclaim_min_bytes = 4 * 1024 * 1024;
  // Flush and compaction run serially and share this staging limit. It
  // covers decoded points, not the file encoder, index or process RSS.
  std::uint64_t maintenance_point_bytes = 48 * 1024 * 1024;
  // Upper bound on one merge's resident decode arena. It also competes
  // for query_total_source_bytes. Overflow uses private sorted runs.
  std::uint64_t query_decode_bytes = 40 * 1024 * 1024;
};

Result<Config> ValidateConfig(Config config);
std::uint64_t HashSeriesId(SeriesId series_id) noexcept;
std::uint32_t ShardForSeries(SeriesId series_id, const Config& config) noexcept;

}  // namespace tsdb
