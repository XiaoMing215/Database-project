#include "tsdb/config.h"

namespace tsdb {

Result<Config> ValidateConfig(Config config) {
  if (config.shard_count == 0) {
    return Result<Config>::Failure(ErrorCode::InvalidArgument, "shard_count must be positive");
  }
  if (config.window_ms <= 0) {
    return Result<Config>::Failure(ErrorCode::InvalidArgument, "window_ms must be positive");
  }
  if (config.maintenance_queue_limit == 0) {
    return Result<Config>::Failure(ErrorCode::InvalidArgument, "maintenance_queue_limit must be positive");
  }
  if(config.write_queue_limit==0||config.write_group_max==0||
     config.write_group_max>config.write_queue_limit||config.write_group_wait_us>1000000||
     config.shard_worker_threads==0||config.shard_worker_threads>4){
    return Result<Config>::Failure(ErrorCode::InvalidArgument,"invalid write group configuration");
  }
  if (config.write_inflight_bytes < sizeof(DataPoint)) {
    return Result<Config>::Failure(ErrorCode::InvalidArgument,"write_inflight_bytes must hold one data point");
  }
  if (config.memtable_soft_bytes == 0 ||
      config.memtable_hard_bytes < config.memtable_soft_bytes ||
      config.memtable_hard_bytes < 256 * (sizeof(DataPoint) + sizeof(CommitVersion))) {
    return Result<Config>::Failure(ErrorCode::InvalidArgument, "invalid MemTable block limits");
  }
  if (config.query_file_limit == 0 || config.query_source_bytes == 0 ||
      config.query_total_source_bytes == 0 || config.query_decode_bytes < 8192 ||
      config.query_concurrency_limit == 0) {
    return Result<Config>::Failure(ErrorCode::InvalidArgument, "invalid query resource limits");
  }
  if (config.compaction_trigger_segments < 2) {
    return Result<Config>::Failure(ErrorCode::InvalidArgument, "invalid compaction trigger");
  }
  if (config.maintenance_point_bytes < sizeof(DataPoint)) {
    return Result<Config>::Failure(ErrorCode::InvalidArgument,"maintenance buffer must hold one point");
  }
  if (config.compaction_max_input_bytes == 0) {
    return Result<Config>::Failure(ErrorCode::InvalidArgument, "invalid compaction input limit");
  }
  if (config.log_reclaim_min_bytes == 0) {
    return Result<Config>::Failure(ErrorCode::InvalidArgument, "invalid log reclaim threshold");
  }
  return Result<Config>::Success(config);
}

std::uint64_t HashSeriesId(SeriesId series_id) noexcept {
  // SplitMix64 finalizer, fixed input and constants across processes/platforms.
  std::uint64_t x = series_id + UINT64_C(0x9e3779b97f4a7c15);
  x = (x ^ (x >> 30)) * UINT64_C(0xbf58476d1ce4e5b9);
  x = (x ^ (x >> 27)) * UINT64_C(0x94d049bb133111eb);
  return x ^ (x >> 31);
}

std::uint32_t ShardForSeries(SeriesId series_id, const Config& config) noexcept {
  return static_cast<std::uint32_t>(HashSeriesId(series_id) % config.shard_count);
}

}  // namespace tsdb
