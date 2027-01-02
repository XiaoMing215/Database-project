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
struct QuerySpillStats {
  std::atomic<std::uint64_t> runs{0},bytes{0};
};
inline constexpr std::uint64_t kMinimumDecodeBytes=8192;
// Leaves room for 64 run heads, one output buffer and a transient read.
inline constexpr std::uint64_t kRunWorkspaceBytes=320*1024;
struct QueryLease {
  std::shared_ptr<QuerySpillStats> spill;
  std::shared_ptr<std::atomic<std::uint64_t>> used;
  std::uint64_t bytes=0,total_limit=0;
  // Optional read-ahead / decode growth cannot consume the space needed
  // by later cursors to pin a snapshot and to make progress.
  std::shared_ptr<std::atomic<std::uint64_t>> elastic;
  std::uint64_t elastic_limit=0,extra=0;
  static bool Claim(std::atomic<std::uint64_t>& counter,std::uint64_t amount,std::uint64_t limit){
    auto current=counter.load(std::memory_order_relaxed);
    do {
      if(current>limit||amount>limit-current)return false;
    } while(!counter.compare_exchange_weak(current,current+amount,std::memory_order_relaxed));
    return true;
  }
  bool Reserve(std::uint64_t amount,bool optional=false){
    if(optional&&elastic&&!Claim(*elastic,amount,elastic_limit))return false;
    if(!Claim(*used,amount,total_limit)){
      if(optional&&elastic)elastic->fetch_sub(amount,std::memory_order_relaxed);
      return false;
    }
    if(optional&&elastic)extra+=amount;
    bytes+=amount;
    return true;
  }
  std::shared_ptr<QueryPermit> permit;
  ~QueryLease(){
    if(bytes)used->fetch_sub(bytes,std::memory_order_relaxed);
    if(extra)elastic->fetch_sub(extra,std::memory_order_relaxed);
  }
};
using BlockKeyOrder=std::pair<std::int64_t,SeriesId>;
struct QueryFile {
  SegmentInfo info;
  std::shared_ptr<SegmentFile> file;
  // Lower bound for the next unread block, refined as each page is built.
  BlockKeyOrder next;
};
struct PendingBlock {
  BlockRef block;
  SeriesId id;
  std::size_t file;
  BlockKeyOrder key() const {return {block.first,id};}
};
// File pins, immutable block prefixes and the ID filter may be shared.
// No per-reader position, permit or decode buffer belongs to this object.
struct QuerySnapshot {
  std::shared_ptr<QueryLease> charge;
  std::set<SeriesId> ids;
  std::vector<QueryFile> files;
  std::vector<SeriesView> memory;
  CommitVersion version=0,generation=0;
  std::int64_t start=0,end=0,cutoff=0;
  std::size_t page_capacity=0;
};
struct QuerySources {
  std::filesystem::path root;
  std::uint64_t decode_limit=0,decode_reserved=kMinimumDecodeBytes;
  std::shared_ptr<const QuerySnapshot> snapshot;
  std::size_t page_capacity=0;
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
