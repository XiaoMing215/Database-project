#include "query.h"
#include <algorithm>
#include <atomic>
#include <bit>
#include <map>
#include <optional>
#include <queue>
#include <tuple>
#include <utility>

namespace tsdb::internal {
QueryPermit::~QueryPermit(){if(owner_)owner_->Release();}
Result<std::shared_ptr<QueryPermit>> QueryPermitPool::Acquire(){
  std::unique_lock lock(mutex_);cv_.wait(lock,[&]{return active_<limit_;});++active_;
  peak_=std::max(peak_,active_);lock.unlock();
  try{return Result<std::shared_ptr<QueryPermit>>::Success(
      std::make_shared<QueryPermit>(shared_from_this()));}
  catch(const std::bad_alloc&){Release();return Result<std::shared_ptr<QueryPermit>>::Failure(
      ErrorCode::ResourceExhausted,"cannot allocate query permit");}
}
void QueryPermitPool::Release() noexcept {
  {std::lock_guard lock(mutex_);if(active_>0)--active_;}cv_.notify_one();
}
std::uint64_t QueryPermitPool::Active() const {std::lock_guard lock(mutex_);return active_;}
std::uint64_t QueryPermitPool::Peak() const {std::lock_guard lock(mutex_);return peak_;}
namespace {
std::atomic<std::uint64_t> stats_hits{0};
std::int64_t BucketStartOf(std::int64_t time,std::int64_t start,std::int64_t window){
  auto offset=static_cast<std::uint64_t>(time)-static_cast<std::uint64_t>(start);
  return std::bit_cast<std::int64_t>(static_cast<std::uint64_t>(start)+
      (offset/static_cast<std::uint64_t>(window))*static_cast<std::uint64_t>(window));
}
std::int64_t BucketEndOf(std::int64_t bucket,std::int64_t end,std::int64_t window){
  auto left=static_cast<std::uint64_t>(end)-static_cast<std::uint64_t>(bucket);
  if(left<=static_cast<std::uint64_t>(window))return end;
  return std::bit_cast<std::int64_t>(static_cast<std::uint64_t>(bucket)+static_cast<std::uint64_t>(window));
}
const DataPoint& At(const SeriesView& view,std::size_t pos){
  return (*view.blocks[pos/kMemBlockPoints])[pos%kMemBlockPoints].point;
}
struct Source {
  bool disk=false;
  SeriesView memory{};
  SegmentSeries segment{};
  std::size_t pos=0,block=0,buffer_pos=0;
  std::vector<DataPoint> buffer;
  std::optional<DataPoint> current;
  Result<bool> Advance(std::int64_t start,std::int64_t end){
    current.reset();
    if(!disk){
      while(pos<memory.size){auto point=At(memory,pos++);
        if(point.timestamp<start)continue;
        if(point.timestamp>=end)return Result<bool>::Success(false);
        current=point;return Result<bool>::Success(true);}
      return Result<bool>::Success(false);
    }
    for(;;){
      if(buffer_pos<buffer.size()){
        auto point=buffer[buffer_pos++];
        if(point.timestamp<start)continue;
        if(point.timestamp>=end)return Result<bool>::Success(false);
        current=point;return Result<bool>::Success(true);
      }
      if(block>=segment.blocks.size())return Result<bool>::Success(false);
      auto read=segment.file->ReadBlock(segment.id,segment.blocks[block++]);
      if(!read)return Result<bool>::Failure(read.error().code,read.error().message);
      buffer=std::move(read.value());buffer_pos=0;
    }
  }
};
struct Entry {std::int64_t time;SeriesId id;std::size_t source;};
struct Later {bool operator()(const Entry& a,const Entry& b)const{
  return std::tie(a.time,a.id)>std::tie(b.time,b.id);}};
// The merge consumes blocks by (first timestamp, series id). Keep only
// the earliest page and remember the first deferred key in each pinned
// file. A series cannot have two blocks starting at the same timestamp.
class IndexPages {
 public:
  explicit IndexPages(QuerySources& sources)
      :files_(std::move(sources.files)),ids_(std::move(sources.ids)),capacity_(sources.page_capacity){
    page_.reserve(capacity_);
    order_.reserve(files_.size());
    for(std::size_t i=0;i<files_.size();++i)order_.push_back(i);
  }
  bool empty() const {return page_.empty();}
  bool exhausted() const {return order_.empty()&&page_.empty();}
  const PendingBlock& next() const {return page_.back();}
  void pop(){page_.pop_back();}
  Result<std::vector<DataPoint>> Read(const PendingBlock& item)const{
    // A multi-page stream should not evict cached point reads.
    return files_[item.file].file->ReadBlock(item.id,item.block,!streaming_);
  }
  void Close(){
    std::vector<QueryFile>().swap(files_);ids_.clear();
    std::vector<std::size_t>().swap(order_);
    std::vector<PendingBlock>().swap(page_);
  }
  Result<bool> Fill(std::int64_t start,std::int64_t end){
    const BlockKeyOrder done{std::numeric_limits<std::int64_t>::max(),0};
    auto less=[](const PendingBlock& a,const PendingBlock& b){return a.key()<b.key();};
    auto defer=[&](const PendingBlock& item){
      auto& key=files_[item.file].next;
      key=std::min(key,item.key());
    };
    std::sort(order_.begin(),order_.end(),[&](auto a,auto b){return files_[a].next<files_[b].next;});
    for(auto i:order_){
      auto& run=files_[i];
      const auto lower=run.next;
      if(page_.size()==capacity_&&lower>page_.front().key())break;
      run.next=done;
      auto read=VisitSegmentBlocks(*run.file,run.info,ids_,start,end,[&](SeriesId id,const BlockRef& block){
        PendingBlock item{block,id,i};
        if(item.key()<lower)return;
        if(page_.size()==capacity_){
          if(!less(item,page_.front())){defer(item);return;}
          std::pop_heap(page_.begin(),page_.end(),less);
          defer(page_.back());page_.pop_back();
        }
        page_.push_back(item);
        std::push_heap(page_.begin(),page_.end(),less);
      });
      if(!read)return read;
    }
    std::erase_if(order_,[&](auto i){return files_[i].next==done;});
    if(!order_.empty())streaming_=true;
    std::sort_heap(page_.begin(),page_.end(),less);
    std::reverse(page_.begin(),page_.end());
    return Result<bool>::Success(!page_.empty());
  }
 private:
  std::vector<QueryFile> files_;
  std::set<SeriesId> ids_;
  std::size_t capacity_;
  bool streaming_=false;
  std::vector<std::size_t> order_;
  std::vector<PendingBlock> page_;
};
class MergeCursor final:public Cursor<DataPoint> {
 public:
  MergeCursor(QuerySources sources,std::int64_t start,std::int64_t end):
      start_(std::max(start,sources.cutoff)),end_(end),lease_(std::move(sources.lease)),pages_(sources){
    for(auto& view:sources.memory){Source source;source.memory=std::move(view);sources_.push_back(std::move(source));}
    for(auto& segment:sources.segments){Source source;source.disk=true;source.segment=std::move(segment);
      sources_.push_back(std::move(source));}
    first_slot_=sources_.size();
  }
  Result<bool> Init(){
    for(std::size_t i=0;i<sources_.size();++i){
      auto next=sources_[i].Advance(start_,end_);
      if(!next)return next;
      if(next.value())Push(i);
    }
    return Activate();
  }
  Result<std::optional<DataPoint>> Next() override {
    using Output=Result<std::optional<DataPoint>>;
    if(!pages_.exhausted()&&(pages_.empty()||CanPrecede(pages_.next()))){
      auto ready=Activate();
      if(!ready){Close();return Output::Failure(ready.error().code,ready.error().message);}
    }
    if(heap_.empty()){Close();return Output::Success(std::nullopt);}
    auto entry=heap_.top();heap_.pop();auto point=*sources_[entry.source].current;
    auto next=sources_[entry.source].Advance(start_,end_);
    if(!next){Close();return Output::Failure(next.error().code,next.error().message);}
    if(next.value())Push(entry.source);
    else if(entry.source>=first_slot_)ReleaseSlot(entry.source);
    return Output::Success(point);
  }
  void Close() noexcept override {
    std::vector<Source>().swap(sources_);
    std::vector<std::size_t>().swap(free_);
    heap_={};pages_.Close();lease_.reset();
  }
 private:
  bool CanPrecede(const PendingBlock& item)const{
    return heap_.empty()||item.key()<=BlockKeyOrder{heap_.top().time,heap_.top().id};
  }
  // Overlapping files may interleave even for one series. Activate every
  // block that can precede or tie the heap minimum, including across pages.
  Result<bool> Activate(){
    while(!pages_.exhausted()){
      if(pages_.empty()){
        auto filled=pages_.Fill(start_,end_);
        if(!filled||!filled.value())return filled;
      }
      auto item=pages_.next();
      if(!CanPrecede(item))break;
      pages_.pop();
      std::size_t slot;
      const auto live=buffer_bytes_+item.block.count*sizeof(DataPoint);
      const auto growth=live>buffer_peak_?live-buffer_peak_:0;
      const auto slot_bytes=2*(sizeof(Source)+sizeof(Entry)+sizeof(std::size_t));
      auto extra=growth+(free_.empty()?slot_bytes:0);
      if(extra&&!lease_->Reserve(extra))
        return Result<bool>::Failure(ErrorCode::ResourceExhausted,"concurrent decode budget exceeded");
      buffer_bytes_=live;
      buffer_peak_+=growth;
      if(free_.empty()){
        slot=sources_.size();sources_.emplace_back();sources_.back().disk=true;
      }else{slot=free_.back();free_.pop_back();}
      auto read=pages_.Read(item);
      if(!read)return Result<bool>::Failure(read.error().code,read.error().message);
      auto& source=sources_[slot];
      source.buffer=std::move(read.value());source.buffer_pos=0;
      auto next=source.Advance(start_,end_);
      if(!next)return next;
      if(next.value())Push(slot);else ReleaseSlot(slot);
    }
    return Result<bool>::Success(true);
  }
  void ReleaseSlot(std::size_t i){
    buffer_bytes_-=sources_[i].buffer.size()*sizeof(DataPoint);
    std::vector<DataPoint>().swap(sources_[i].buffer);
    free_.push_back(i);
  }
  void Push(std::size_t i){auto& point=*sources_[i].current;heap_.push({point.timestamp,point.series_id,i});}
  std::int64_t start_,end_;std::vector<Source> sources_;
  std::shared_ptr<QueryLease> lease_;
  IndexPages pages_;
  std::size_t first_slot_=0;
  std::uint64_t buffer_bytes_=0,buffer_peak_=0;
  std::vector<std::size_t> free_;
  std::priority_queue<Entry,std::vector<Entry>,Later> heap_;
};
struct Accum {std::uint64_t count=0;double sum=0,min=0,max=0;};
class BucketCursor final:public Cursor<AggregateResult> {
 public:
  BucketCursor(CursorPtr<DataPoint> scan,std::int64_t start,std::int64_t end,
      std::int64_t window,AggregateOperation operation):scan_(std::move(scan)),start_(start),
      end_(end),window_(window),operation_(operation){}
  Result<std::optional<AggregateResult>> Next() override {
    while(output_pos_>=output_.size()){
      output_.clear();output_pos_=0;
      auto filled=Fill();
      if(!filled){Close();return Result<std::optional<AggregateResult>>::Failure(filled.error().code,filled.error().message);}
      if(!filled.value()){Close();return Result<std::optional<AggregateResult>>::Success(std::nullopt);}
    }
    return Result<std::optional<AggregateResult>>::Success(output_[output_pos_++]);
  }
  void Close() noexcept override {if(scan_)scan_->Close();scan_.reset();output_.clear();pending_.reset();}
 private:
  std::int64_t BucketStart(std::int64_t time)const{
    auto offset=static_cast<std::uint64_t>(time)-static_cast<std::uint64_t>(start_);
    return std::bit_cast<std::int64_t>(static_cast<std::uint64_t>(start_)+
        (offset/static_cast<std::uint64_t>(window_))*static_cast<std::uint64_t>(window_));
  }
  std::int64_t BucketEnd(std::int64_t start)const{
    auto left=static_cast<std::uint64_t>(end_)-static_cast<std::uint64_t>(start);
    if(left<=static_cast<std::uint64_t>(window_))return end_;
    return std::bit_cast<std::int64_t>(static_cast<std::uint64_t>(start)+static_cast<std::uint64_t>(window_));
  }
  Result<bool> Fill(){
    if(!scan_)return Result<bool>::Success(false);
    std::map<SeriesId,Accum> bucket;std::optional<std::int64_t> current;
    for(;;){
      std::optional<DataPoint> point;
      if(pending_){point=pending_;pending_.reset();}
      else {auto next=scan_->Next();if(!next)return Result<bool>::Failure(next.error().code,next.error().message);
        point=std::move(next.value());}
      if(!point){if(!current)return Result<bool>::Success(false);break;}
      auto start=BucketStart(point->timestamp);
      if(current&&start!=*current){pending_=point;break;}
      current=start;auto& a=bucket[point->series_id];
      if(a.count==0)a.min=a.max=point->value;
      ++a.count;a.sum+=point->value;a.min=std::min(a.min,point->value);
      a.max=std::max(a.max,point->value);
    }
    for(auto [id,a]:bucket){AggregateResult result{id,*current,BucketEnd(*current),a.count};
      switch(operation_){case AggregateOperation::Count:break;
        case AggregateOperation::Sum:result.result=a.sum;break;
        case AggregateOperation::Min:result.result=a.min;break;
        case AggregateOperation::Max:result.result=a.max;break;
        case AggregateOperation::Avg:result.result=a.sum/static_cast<double>(a.count);break;}
      output_.push_back(std::move(result));}
    return Result<bool>::Success(true);
  }
  CursorPtr<DataPoint> scan_;std::int64_t start_,end_,window_;AggregateOperation operation_;
  std::optional<DataPoint> pending_;std::vector<AggregateResult> output_;std::size_t output_pos_=0;
};
class FullBlockCursor final:public Cursor<AggregateResult> {
 public:
  FullBlockCursor(SegmentSeries series,std::shared_ptr<QueryLease> lease,std::int64_t start,std::int64_t end,
      std::int64_t window,AggregateOperation operation):series_(std::move(series)),lease_(std::move(lease)),
      start_(start),end_(end),window_(window),operation_(operation){}
  Result<std::optional<AggregateResult>> Next() override {
    if(position_>=series_.blocks.size()){Close();return Result<std::optional<AggregateResult>>::Success(std::nullopt);}
    auto bucket=BucketStartOf(series_.blocks[position_].first,start_,window_);
    std::uint64_t count=0;double sum=0,min=0,max=0;
    while(position_<series_.blocks.size()&&
          BucketStartOf(series_.blocks[position_].first,start_,window_)==bucket){
      const auto& b=series_.blocks[position_++];
      if(count==0)min=b.min,max=b.max;
      count+=b.count;sum+=b.sum;min=std::min(min,b.min);max=std::max(max,b.max);
      stats_hits.fetch_add(1,std::memory_order_relaxed);
    }
    AggregateResult result{series_.id,bucket,BucketEndOf(bucket,end_,window_),count};
    switch(operation_){case AggregateOperation::Count:break;
      case AggregateOperation::Sum:result.result=sum;break;
      case AggregateOperation::Min:result.result=min;break;
      case AggregateOperation::Max:result.result=max;break;
      case AggregateOperation::Avg:result.result=sum/static_cast<double>(count);break;}
    return Result<std::optional<AggregateResult>>::Success(result);
  }
  void Close() noexcept override {series_.blocks.clear();series_.file.reset();lease_.reset();position_=0;}
 private:
  SegmentSeries series_;std::shared_ptr<QueryLease> lease_;std::size_t position_=0;std::int64_t start_,end_,window_;
  AggregateOperation operation_;
};
} // namespace
std::uint64_t BlockStatsHits() noexcept {return stats_hits.load(std::memory_order_relaxed);}
Result<CursorPtr<DataPoint>> MakeScanCursor(QuerySources sources,std::int64_t start,std::int64_t end){
  auto cursor=std::make_unique<MergeCursor>(std::move(sources),start,end);
  auto initialized=cursor->Init();
  if(!initialized)return Result<CursorPtr<DataPoint>>::Failure(initialized.error().code,initialized.error().message);
  return Result<CursorPtr<DataPoint>>::Success(std::move(cursor));
}
Result<CursorPtr<AggregateResult>> MakeAggregateCursor(QuerySources sources,std::int64_t start,
    std::int64_t end,std::int64_t window_ms,AggregateOperation operation){
  if(sources.memory.empty()&&sources.segments.size()==1){
    auto& series=sources.segments.front();bool eligible=!series.blocks.empty();
    for(const auto& block:series.blocks)if(block.first<std::max(start,sources.cutoff)||block.last>=end||
        BucketStartOf(block.first,start,window_ms)!=BucketStartOf(block.last,start,window_ms))eligible=false;
    if(eligible)return Result<CursorPtr<AggregateResult>>::Success(std::make_unique<FullBlockCursor>(
        std::move(series),std::move(sources.lease),start,end,window_ms,operation));
  }
  auto scan=MakeScanCursor(std::move(sources),start,end);
  if(!scan)return Result<CursorPtr<AggregateResult>>::Failure(scan.error().code,scan.error().message);
  return Result<CursorPtr<AggregateResult>>::Success(
      std::make_unique<BucketCursor>(std::move(scan.value()),start,end,window_ms,operation));
}
} // namespace tsdb::internal
