#pragma once

#include <filesystem>
#include <memory>
#include <set>
#include <span>
#include <vector>

#include "tsdb/config.h"
#include "tsdb/types.h"

namespace tsdb {

struct EngineMetrics {
  std::vector<std::uint64_t> shard_wal_bytes;
  std::vector<std::uint64_t> shard_fsync_count;
  std::vector<std::uint64_t> shard_fsync_ns;
  std::vector<std::uint64_t> shard_requests;
  std::uint64_t commit_log_bytes=0,commit_fsync_count=0,commit_fsync_ns=0;
  std::uint64_t coordinator_wait_ns=0,validation_rejections=0;
  std::uint64_t group_commits=0,grouped_write_requests=0,max_write_group_size=0;
  std::uint64_t max_parallel_shard_prepares=0;
  std::uint64_t write_validation_reserve_ns=0,write_id_allocation_ns=0;
  std::uint64_t write_prepare_wall_ns=0,write_commit_wall_ns=0,write_apply_publish_ns=0;
  std::uint64_t maintenance_queue_wait_ns=0,maintenance_requests_completed=0;
  std::uint64_t maintenance_enqueue_wait_ns=0,maintenance_queue_peak=0;
  std::uint64_t flush_segment_bytes_written=0;
  std::uint64_t compaction_bytes_read=0,compaction_bytes_written=0;
  std::uint64_t write_backpressure_ns=0,automatic_flushes=0,automatic_flush_failures=0;
  std::uint64_t automatic_compactions=0,automatic_compaction_failures=0;
  std::uint64_t active_memtable_block_bytes=0;
  std::uint64_t query_source_bytes_active=0;
  std::uint64_t query_spill_runs=0,query_spill_bytes=0;
  std::uint64_t query_permit_wait_ns=0,query_capture_ns=0;
  std::uint64_t active_queries=0,peak_active_queries=0;
  std::uint64_t flush_wall_ns=0,compaction_wall_ns=0;
  std::uint64_t flush_operations=0,compaction_operations=0;
  std::uint64_t log_rotations=0,log_bytes_reclaimed=0,log_rotation_failures=0;
  // Retained for source compatibility; generation rotation supersedes hole punching.
  std::uint64_t log_reclaim_punched_bytes=0,log_reclaim_failures=0;
};

class Engine {
 public:
  class DurableState; // Internal implementation type.
  static Result<std::unique_ptr<Engine>> Open(const std::filesystem::path& directory,
                                               Config config = {});

  Engine(const Engine&) = delete;
  Engine& operator=(const Engine&) = delete;
  ~Engine();

  const Config& config() const noexcept { return config_; }
  Result<CommitVersion> Put(DataPoint point);
  Result<CommitVersion> WriteBatch(std::span<const DataPoint> points);
  // Transfer an already converted batch without making another queued copy.
  Result<CommitVersion> WriteOwnedBatch(std::vector<DataPoint> points);
  Result<CursorPtr<DataPoint>> Scan(const std::set<SeriesId>& series_ids,
                                    std::int64_t start, std::int64_t end);
  Result<CursorPtr<AggregateResult>> Aggregate(const std::set<SeriesId>& series_ids,
                                                std::int64_t start, std::int64_t end,
                                                std::int64_t window_ms,
                                                AggregateOperation operation);
  Result<CommitVersion> ExpireBefore(std::int64_t cutoff);
  Result<CommitVersion> Flush();
  Result<CommitVersion> Compact();
  EngineMetrics GetMetrics() const;

 private:
  explicit Engine(Config config);
  Config config_;
  std::unique_ptr<DurableState> durable_;
};

}  // namespace tsdb
