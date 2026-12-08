#pragma once
#include <atomic>
#include <condition_variable>
#include <memory>
#include <mutex>
#include "phase02_internal.h"
#include "segment_index.h"

namespace tsdb::internal {
class QueryPermitPool;
struct QueryPermit {
  explicit QueryPermit(std::shared_ptr<QueryPermitPool> owner):owner_(std::move(owner)){}
  ~QueryPermit();
 private:
  std::shared_ptr<QueryPermitPool> owner_;
};
class QueryPermitPool:public std::enable_shared_from_this<QueryPermitPool> {
 public:
  explicit QueryPermitPool(std::uint32_t limit):limit_(limit){}
  Result<std::shared_ptr<QueryPermit>> Acquire();
  std::uint64_t Active() const;
  std::uint64_t Peak() const;
 private:
  friend struct QueryPermit;
  void Release() noexcept;
  const std::uint32_t limit_;
  mutable std::mutex mutex_;
  std::condition_variable cv_;
  std::uint64_t active_=0,peak_=0;
};
struct QueryLease {
  std::shared_ptr<std::atomic<std::uint64_t>> used;
  std::uint64_t bytes=0;
  std::shared_ptr<QueryPermit> permit;
  ~QueryLease(){if(bytes)used->fetch_sub(bytes,std::memory_order_relaxed);}
};
struct QuerySources {
  std::vector<SeriesView> memory;
  std::vector<SegmentSeries> segments;
  CommitVersion version=0,manifest_generation=0;
  std::int64_t cutoff=std::numeric_limits<std::int64_t>::min();
  std::shared_ptr<QueryLease> lease;
  std::shared_ptr<QueryPermit> permit;
};
std::uint64_t BlockStatsHits() noexcept;
Result<CursorPtr<DataPoint>> MakeScanCursor(QuerySources sources,
                                    std::int64_t start,std::int64_t end);
Result<CursorPtr<AggregateResult>> MakeAggregateCursor(QuerySources sources,
    std::int64_t start,std::int64_t end,std::int64_t window_ms,AggregateOperation operation);
} // namespace tsdb::internal
