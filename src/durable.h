#pragma once
#include <filesystem>
#include <condition_variable>
#include <atomic>
#include <chrono>
#include <deque>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <span>
#include <shared_mutex>
#include <thread>
#include "tsdb/engine.h"
#include "phase02_internal.h"
#include "manifest.h"
#include "query.h"
#include "compaction.h"
#include "tsdb/write_budget.h"

namespace tsdb {
namespace internal {
Result<std::vector<DataPoint>> RecoverSnapshotForTest(const std::filesystem::path& path, Config config);
}
class Engine::DurableState {
 public:
  static Result<std::unique_ptr<DurableState>> Open(const std::filesystem::path& path, Config config);
  ~DurableState();
  Result<CommitVersion> Write(std::span<const DataPoint> points,std::vector<DataPoint> owned={});
  Result<CommitVersion> Expire(std::int64_t cutoff);
  Result<CommitVersion> Flush();
  Result<CommitVersion> Compact();
  EngineMetrics SnapshotMetrics();
  Result<internal::QuerySources> Capture(const std::set<SeriesId>& ids,std::int64_t start,std::int64_t end);
 private:
  struct MutationRequest;
  friend Result<std::vector<DataPoint>> internal::RecoverSnapshotForTest(const std::filesystem::path&, Config);
  DurableState(std::filesystem::path path, Config config)
      : path_(std::move(path)), config_(config), memory_(config),
        write_budget_(config.write_inflight_bytes),
        query_permit_pool_(std::make_shared<internal::QueryPermitPool>(config.query_concurrency_limit)) {
    metrics_.shard_wal_bytes.resize(config.shard_count);
    metrics_.shard_fsync_count.resize(config.shard_count);
    metrics_.shard_fsync_ns.resize(config.shard_count);
    metrics_.shard_requests.resize(config.shard_count);
  }
  Result<CommitVersion> Recover();
  Result<CommitVersion> AllocateId();
  Result<std::vector<CommitVersion>> AllocateIds(std::size_t count);
  Result<CommitVersion> FlushImpl();
  Result<CommitVersion> CompactImpl();
  Result<CommitVersion> EnqueueMaintenance(bool compact);
  void ScheduleAutoFlush();
  void ScheduleAutoCompaction();
  void CollectRetired();
  Result<CommitVersion> CleanupOrphans();
  Result<CommitVersion> RotateCheckpointLogs(internal::Checkpoint& checkpoint);
  Result<CommitVersion> CleanupObsoleteLogs(bool count_metrics);
  void WorkerLoop();
  void MutationLoop();
  void ShardWorkerLoop();
  void ProcessWriteGroup(std::vector<std::shared_ptr<MutationRequest>> requests);
  void ProcessExpire(const std::shared_ptr<MutationRequest>& request);
  std::filesystem::path path_;
  Config config_;
  internal::CommitCoordinator memory_;
  internal::WriteBudget write_budget_;
  std::mutex mutex_;
  std::shared_mutex log_epoch_mutex_;
  enum class MutationKind { Write, Expire };
  struct MutationRequest {
    MutationKind kind=MutationKind::Write;
    internal::WriteBudget::Lease payload_lease;
    std::vector<DataPoint> points;
    std::int64_t cutoff=0;
    std::promise<Result<CommitVersion>> promise;
    std::chrono::steady_clock::time_point enqueued_at;
    std::atomic<bool> completed=false;
    void Complete(Result<CommitVersion> result){
      if(!completed.exchange(true))promise.set_value(std::move(result));
    }
  };
  struct ShardPrepareResult {
    bool okay=false;
    std::uint64_t bytes=0,fsync_count=0,fsync_ns=0;
  };
  struct ShardPrepareTask {
    std::uint32_t shard=0;
    std::uint64_t generation=0;
    std::vector<std::pair<CommitVersion,std::vector<DataPoint>>> batches;
    std::promise<ShardPrepareResult> promise;
  };
  std::mutex mutation_mutex_;
  std::condition_variable mutation_cv_,mutation_space_cv_;
  std::deque<std::shared_ptr<MutationRequest>> mutation_requests_;
  std::thread mutation_worker_;
  bool stop_mutation_=false;
  std::mutex shard_worker_mutex_;
  std::condition_variable shard_worker_cv_;
  std::deque<std::shared_ptr<ShardPrepareTask>> shard_tasks_;
  std::vector<std::thread> shard_workers_;
  bool stop_shard_workers_=false;
  std::atomic<std::uint64_t> active_shard_prepares_{0},peak_shard_prepares_{0};
  std::mutex flush_mutex_;
  std::mutex worker_mutex_;
  std::condition_variable worker_cv_;
  std::condition_variable memory_cv_;
  struct MaintenanceRequest {
    bool compact;
    std::promise<Result<CommitVersion>> promise;
    std::chrono::steady_clock::time_point enqueued_at;
  };
  std::deque<MaintenanceRequest> maintenance_requests_;
  std::thread worker_;
  bool stop_worker_ = false;
  bool auto_flush_requested_ = false;
  bool auto_compact_requested_ = false;
  bool auto_flush_running_ = false;
  bool auto_compact_running_ = false;
  std::chrono::steady_clock::time_point auto_flush_enqueued_at_{};
  std::chrono::steady_clock::time_point auto_compact_enqueued_at_{};
  CommitVersion next_id_ = 1;
  internal::Checkpoint checkpoint_;
  std::uint64_t active_log_generation_=0;
  std::vector<internal::SegmentInfo> segments_;
  std::vector<internal::SegmentInfo> retired_;
  std::map<std::filesystem::path,std::vector<std::weak_ptr<internal::SegmentFile>>> pins_;
  std::atomic<std::size_t> active_captures_{0};
  std::shared_ptr<std::atomic<std::uint64_t>> query_source_bytes_active_=
      std::make_shared<std::atomic<std::uint64_t>>(0);
  std::shared_ptr<std::atomic<std::uint64_t>> query_elastic_=
      std::make_shared<std::atomic<std::uint64_t>>(0);
  std::weak_ptr<const internal::QuerySnapshot> last_snapshot_;
  std::shared_ptr<internal::QuerySpillStats> query_spill_=std::make_shared<internal::QuerySpillStats>();
  std::shared_ptr<internal::QueryPermitPool> query_permit_pool_;
  std::atomic<std::uint64_t> query_permit_wait_ns_{0},query_capture_ns_{0};
  bool fatal_ = false;
  EngineMetrics metrics_;
};
}  // namespace tsdb
