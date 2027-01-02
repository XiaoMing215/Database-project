#include "phase02_internal.h"
#include <algorithm>
#include <tuple>

namespace tsdb::internal {
CommitCoordinator::CommitCoordinator(Config config) : config_(config), shards_(config.shard_count) {}
void CommitCoordinator::SeriesBuffer::Append(const DataPoint& point, CommitVersion version) {
  if (size / kMemBlockPoints == blocks.size()) blocks.push_back(std::make_shared<std::array<StoredPoint, kMemBlockPoints>>());
  (*blocks[size / kMemBlockPoints])[size % kMemBlockPoints] = {point,version};
  ++size;
  committed_last_timestamp = point.timestamp;
}
void CommitCoordinator::SeriesBuffer::ReserveMore(std::size_t count) {
  auto needed = (size + count + kMemBlockPoints - 1) / kMemBlockPoints;
  blocks.reserve(needed);
  while (blocks.size() < needed) blocks.push_back(std::make_shared<std::array<StoredPoint, kMemBlockPoints>>());
}
CommitCoordinator::SeriesBuffer* CommitCoordinator::Find(SeriesId id) {
  auto& series = shards_[ShardForSeries(id, config_)].series;
  auto found = series.find(id);
  return found == series.end() ? nullptr : &found->second;
}
const CommitCoordinator::SeriesBuffer* CommitCoordinator::Find(SeriesId id) const {
  const auto& series = shards_[ShardForSeries(id, config_)].series;
  auto found = series.find(id);
  return found == series.end() ? nullptr : &found->second;
}
Result<CommitVersion> CommitCoordinator::Validate(std::span<const DataPoint> points) const {
  std::lock_guard lock(mutex_);
  if (points.empty()) return Result<CommitVersion>::Failure(ErrorCode::InvalidArgument, "empty batch");
  std::unordered_map<SeriesId, std::int64_t> candidate;
  for (const auto& point : points) {
    if (point.timestamp < cutoff_)
      return Result<CommitVersion>::Failure(ErrorCode::BelowExpireCutoff, "point below cutoff");
    auto pending = candidate.find(point.series_id);
    std::optional<std::int64_t> previous;
    if (pending != candidate.end()) previous = pending->second;
    else if (auto* series = Find(point.series_id)) {
      previous = series->committed_last_timestamp;
      if (series->reserved_last_timestamp && (!previous || *series->reserved_last_timestamp > *previous))
        previous = series->reserved_last_timestamp;
    }
    if (previous && point.timestamp <= *previous)
      return Result<CommitVersion>::Failure(ErrorCode::TimestampNotIncreasing, "timestamp not increasing");
    candidate[point.series_id] = point.timestamp;
  }
  return Result<CommitVersion>::Success(version_ + 1);
}
Result<CommitVersion> CommitCoordinator::ReserveCapacity(std::span<const DataPoint> points) {
  std::lock_guard lock(mutex_);
  std::unordered_map<SeriesId, std::size_t> counts;
  for (const auto& point : points) ++counts[point.series_id];
  try {
    for (auto [id, count] : counts) {
      auto& series=shards_[ShardForSeries(id, config_)].series[id];
      auto before=series.blocks.size();
      try {series.ReserveMore(count);}
      catch (...) {
        active_block_bytes_+=(series.blocks.size()-before)*sizeof(std::array<StoredPoint,kMemBlockPoints>);
        throw;
      }
      active_block_bytes_+=(series.blocks.size()-before)*sizeof(std::array<StoredPoint,kMemBlockPoints>);
    }
  } catch (const std::bad_alloc&) {
    return Result<CommitVersion>::Failure(ErrorCode::PersistenceError, "cannot reserve apply capacity");
  }
  return Result<CommitVersion>::Success(version_ + 1);
}
Result<CommitVersion> CommitCoordinator::ValidateAndReserve(
    std::span<const DataPoint> points,std::uint64_t hard_bytes) {
  std::lock_guard lock(mutex_);
  if(points.empty())return Result<CommitVersion>::Failure(ErrorCode::InvalidArgument,"empty batch");
  std::unordered_map<SeriesId,std::int64_t> candidate;
  std::unordered_map<SeriesId,std::size_t> counts;
  for(const auto& point:points){
    if(point.timestamp<cutoff_)
      return Result<CommitVersion>::Failure(ErrorCode::BelowExpireCutoff,"point below cutoff");
    auto pending=candidate.find(point.series_id);std::optional<std::int64_t> previous;
    if(pending!=candidate.end())previous=pending->second;
    else if(auto* series=Find(point.series_id)){
      previous=series->committed_last_timestamp;
      if(series->reserved_last_timestamp&&(!previous||*series->reserved_last_timestamp>*previous))
        previous=series->reserved_last_timestamp;
    }
    if(previous&&point.timestamp<=*previous)
      return Result<CommitVersion>::Failure(ErrorCode::TimestampNotIncreasing,"timestamp not increasing");
    candidate[point.series_id]=point.timestamp;++counts[point.series_id];
    // One distinct series needs at least one block even after flushing.
    // Bound the two validation maps before allocating all input keys.
    if(counts.size()>hard_bytes/sizeof(std::array<StoredPoint,kMemBlockPoints>))
      return Result<CommitVersion>::Failure(ErrorCode::ResourceExhausted,"batch has too many distinct series");
  }
  std::uint64_t projected=active_block_bytes_;
  for(const auto& [id,count]:counts){
    auto* series=Find(id);auto size=series?series->size:0;
    auto reserved=series?series->reserved_point_count:0;
    auto existing=series?series->blocks.size():0;
    auto needed=(size+reserved+count+kMemBlockPoints - 1)/kMemBlockPoints;
    if(needed>existing)projected+=(needed-existing)*sizeof(std::array<StoredPoint,kMemBlockPoints>);
  }
  if(projected>hard_bytes)
    return Result<CommitVersion>::Failure(ErrorCode::ResourceExhausted,"MemTable block limit exceeded");
  try{
    for(const auto& [id,count]:counts){
      auto& series=shards_[ShardForSeries(id,config_)].series[id];
      auto needed=(series.size+series.reserved_point_count+count+kMemBlockPoints - 1)/kMemBlockPoints;
      series.blocks.reserve(needed);
      while(series.blocks.size()<needed){
        series.blocks.push_back(std::make_shared<std::array<StoredPoint,kMemBlockPoints>>());
        active_block_bytes_+=sizeof(std::array<StoredPoint,kMemBlockPoints>);
      }
    }
  }catch(const std::bad_alloc&){
    return Result<CommitVersion>::Failure(ErrorCode::PersistenceError,"cannot reserve apply capacity");
  }
  for(const auto& [id,timestamp]:candidate){auto* series=Find(id);
    series->reserved_last_timestamp=timestamp;series->reserved_point_count+=counts[id];}
  return Result<CommitVersion>::Success(version_+1);
}
void CommitCoordinator::ReleaseReservations(std::span<const DataPoint> points) noexcept {
  std::lock_guard lock(mutex_);
  for(const auto& point:points)if(auto* series=Find(point.series_id)){
    if(series->reserved_point_count>0)--series->reserved_point_count;
    if(series->reserved_point_count==0)series->reserved_last_timestamp.reset();
  }
}
CommitVersion CommitCoordinator::ApplyPrepared(std::span<const DataPoint> points, CommitVersion version) noexcept {
  std::lock_guard lock(mutex_);
  for (const auto& point : points) {
    auto* series=Find(point.series_id);
    auto before=series->blocks.size();
    series->Append(point,version);
    active_block_bytes_+=(series->blocks.size()-before)*sizeof(std::array<StoredPoint,kMemBlockPoints>);
    if(series->reserved_point_count>0)--series->reserved_point_count;
    if(series->reserved_point_count==0)series->reserved_last_timestamp.reset();
  }
  version_ = version;
  return version_;
}
Result<CommitVersion> CommitCoordinator::Submit(std::span<const DataPoint> points, bool fail_after_reserve) {
  std::lock_guard lock(mutex_);
  if (points.empty()) return Result<CommitVersion>::Failure(ErrorCode::InvalidArgument, "empty batch");
  std::unordered_map<SeriesId, std::int64_t> candidate;
  for (const auto& point : points) {
    if (point.timestamp < cutoff_)
      return Result<CommitVersion>::Failure(ErrorCode::BelowExpireCutoff, "point below cutoff");
    auto pending = candidate.find(point.series_id);
    std::optional<std::int64_t> previous;
    if (pending != candidate.end()) previous = pending->second;
    else if (auto* series = Find(point.series_id)) {
      previous = series->committed_last_timestamp;
      if (series->reserved_last_timestamp && (!previous || *series->reserved_last_timestamp > *previous))
        previous = series->reserved_last_timestamp;
    }
    if (previous && point.timestamp <= *previous)
      return Result<CommitVersion>::Failure(ErrorCode::TimestampNotIncreasing, "timestamp not increasing");
    candidate[point.series_id] = point.timestamp;
  }
  // Reserve all affected series only after complete validation.
  for (auto [id, timestamp] : candidate)
    shards_[ShardForSeries(id, config_)].series[id].reserved_last_timestamp = timestamp;
  if (fail_after_reserve) {
    for (auto [id, ignored] : candidate) { (void)ignored; Find(id)->reserved_last_timestamp.reset(); }
    return Result<CommitVersion>::Failure(ErrorCode::PersistenceError, "injected pre-commit failure");
  }
  for (const auto& point : points) {
    auto* series=Find(point.series_id);
    auto before=series->blocks.size();
    series->Append(point,version_+1);
    active_block_bytes_+=(series->blocks.size()-before)*sizeof(std::array<StoredPoint,kMemBlockPoints>);
  }
  for (auto [id, ignored] : candidate) { (void)ignored; Find(id)->reserved_last_timestamp.reset(); }
  return Result<CommitVersion>::Success(++version_);
}
Result<CommitVersion> CommitCoordinator::Expire(std::int64_t cutoff) {
  std::lock_guard lock(mutex_);
  if (cutoff < cutoff_) return Result<CommitVersion>::Failure(ErrorCode::CutoffRegression, "cutoff regression");
  if (cutoff == cutoff_) return Result<CommitVersion>::Success(cutoff_version_);
  cutoff_ = cutoff;
  cutoff_version_ = ++version_;
  return Result<CommitVersion>::Success(version_);
}
std::vector<DataPoint> CommitCoordinator::Snapshot() const {
  std::lock_guard lock(mutex_);
  std::vector<DataPoint> result;
  for (const auto& shard : shards_) for (const auto& [id, series] : shard.series) {
    (void)id;
    for (std::size_t i = 0; i < series.size; ++i) result.push_back((*series.blocks[i / kMemBlockPoints])[i % kMemBlockPoints].point);
  }
  std::sort(result.begin(), result.end(), [](const auto& a, const auto& b) {
    return std::tie(a.timestamp, a.series_id) < std::tie(b.timestamp, b.series_id);
  });
  return result;
}
std::optional<std::int64_t> CommitCoordinator::Latest(SeriesId id) const {
  std::lock_guard lock(mutex_);
  auto* series = Find(id);
  return series ? series->committed_last_timestamp : std::nullopt;
}
std::optional<std::int64_t> CommitCoordinator::Reserved(SeriesId id) const {
  std::lock_guard lock(mutex_);
  auto* series = Find(id);
  return series ? series->reserved_last_timestamp : std::nullopt;
}
CommitVersion CommitCoordinator::version() const { std::lock_guard lock(mutex_); return version_; }
std::vector<SeriesView> CommitCoordinator::Capture(const std::set<SeriesId>& ids,
    std::int64_t start,std::int64_t end) const {
  std::lock_guard lock(mutex_);
  std::vector<SeriesView> result;
  for(auto id:ids) if(auto* series=Find(id); series && series->size>0) {
    const auto last=series->size-1;
    if((*series->blocks.front())[0].point.timestamp>=end||
       (*series->blocks[last/kMemBlockPoints])[last%kMemBlockPoints].point.timestamp<std::max(start,cutoff_))
      continue;
    SeriesView view{id,{},series->size};
    view.blocks.reserve((series->size+kMemBlockPoints - 1)/kMemBlockPoints);
    for(std::size_t i=0;i<(series->size+kMemBlockPoints - 1)/kMemBlockPoints;++i)view.blocks.push_back(series->blocks[i]);
    result.push_back(std::move(view));
  }
  return result;
}
std::vector<SeriesView> CommitCoordinator::CaptureAll() const {
  std::lock_guard lock(mutex_);
  std::vector<SeriesView> result;
  for(const auto& shard:shards_)for(const auto& [id,series]:shard.series){
    if(series.size==0)continue;
    SeriesView view{id,{},series.size};
    view.blocks.reserve((series.size+kMemBlockPoints - 1)/kMemBlockPoints);
    for(std::size_t i=0;i<(series.size+kMemBlockPoints - 1)/kMemBlockPoints;++i)view.blocks.push_back(series.blocks[i]);
    result.push_back(std::move(view));
  }
  return result;
}
void CommitCoordinator::RestoreLast(SeriesId id,std::int64_t timestamp) {
  std::lock_guard lock(mutex_);
  auto& series=shards_[ShardForSeries(id,config_)].series[id];
  if(!series.committed_last_timestamp||timestamp>*series.committed_last_timestamp)
    series.committed_last_timestamp=timestamp;
}
void CommitCoordinator::RestoreVersion(CommitVersion version) {
  std::lock_guard lock(mutex_);version_=version;
}
void CommitCoordinator::ApplyExpire(std::int64_t cutoff, CommitVersion version) noexcept {
  std::lock_guard lock(mutex_);cutoff_=cutoff;cutoff_version_=version;version_=version;
}
std::int64_t CommitCoordinator::cutoff() const {std::lock_guard lock(mutex_);return cutoff_;}
CommitVersion CommitCoordinator::cutoff_version() const {std::lock_guard lock(mutex_);return cutoff_version_;}
std::vector<std::pair<SeriesId,std::int64_t>> CommitCoordinator::LastTimestamps() const {
  std::lock_guard lock(mutex_);
  std::vector<std::pair<SeriesId,std::int64_t>> result;
  for(const auto& shard:shards_)for(const auto& [id,series]:shard.series)
    if(series.committed_last_timestamp)result.emplace_back(id,*series.committed_last_timestamp);
  std::sort(result.begin(),result.end(),[](const auto& a,const auto& b){return a.first<b.first;});
  return result;
}
std::uint64_t CommitCoordinator::ActiveBlockBytes() const {
  std::lock_guard lock(mutex_);
  return active_block_bytes_;
}
std::uint64_t CommitCoordinator::ProjectedBlockBytes(std::span<const DataPoint> points) const {
  std::lock_guard lock(mutex_);
  std::unordered_map<SeriesId,std::size_t> counts;
  for(const auto& point:points)++counts[point.series_id];
  std::uint64_t bytes=active_block_bytes_;
  for(const auto& [id,count]:counts){
    auto* series=Find(id);
    auto needed=((series?series->size+series->reserved_point_count:0)+count+kMemBlockPoints - 1)/kMemBlockPoints;
    auto existing=series?series->blocks.size():0;
    if(needed>existing)bytes+=(needed-existing)*sizeof(std::array<StoredPoint,kMemBlockPoints>);
  }
  return bytes;
}
void CommitCoordinator::ClearThrough(CommitVersion version) {
  auto prepared=PrepareClearThrough(version);
  if(!prepared)throw std::bad_alloc();
  prepared.value()();
}
Result<std::function<void()>> CommitCoordinator::PrepareClearThrough(CommitVersion version) {
  std::lock_guard lock(mutex_);
  using Replacement=std::pair<SeriesBuffer*,SeriesBuffer>;
  std::vector<Replacement> staged;
  std::uint64_t retained_bytes=0;
  try {
    for(auto& shard:shards_)for(auto& [id,series]:shard.series){
      (void)id;SeriesBuffer retained;
      for(std::size_t i=0;i<series.size;++i){auto stored=(*series.blocks[i/kMemBlockPoints])[i%kMemBlockPoints];
        if(stored.version>version)retained.Append(stored.point,stored.version);}
      retained.committed_last_timestamp=series.committed_last_timestamp;
      retained_bytes+=retained.blocks.size()*sizeof(std::array<StoredPoint,kMemBlockPoints>);
      staged.emplace_back(&series,std::move(retained));
    }
    std::function<void()> install=[this,retained_bytes,staged=std::move(staged)]() mutable noexcept {
      std::lock_guard lock(mutex_);
      for(auto& [target,replacement]:staged)*target=std::move(replacement);
      active_block_bytes_=retained_bytes;
    };
    return Result<std::function<void()>>::Success(std::move(install));
  } catch(const std::bad_alloc&) {
    return Result<std::function<void()>>::Failure(ErrorCode::PersistenceError,
        "cannot prepare MemTable handoff");
  }
}
}  // namespace tsdb::internal
