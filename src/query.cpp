#include "query.h"
#include "query_runs.h"
#include <algorithm>
#include <atomic>
#include <bit>
#include <cmath>
#include <unordered_map>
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
  SegmentSeries segment{};
  std::size_t block=0,buffer_pos=0;
  std::vector<DataPoint> buffer;
  std::optional<DataPoint> current;
  Result<bool> Advance(std::int64_t start,std::int64_t end){
    current.reset();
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
      :snapshot_(sources.snapshot),capacity_(sources.page_capacity){
    if(!snapshot_)return;
    page_.reserve(capacity_);
    order_.reserve(snapshot_->files.size());
    next_.reserve(snapshot_->files.size());
    for(const auto& file:snapshot_->files){
      order_.push_back(next_.size());
      next_.push_back(file.next);
    }
  }
  bool empty() const {return page_.empty();}
  bool exhausted() const {return order_.empty()&&page_.empty();}
  const PendingBlock& next() const {return page_.back();}
  void pop(){page_.pop_back();}
  Result<std::vector<DataPoint>> Read(const PendingBlock& item)const{
    // A multi-page stream should not evict cached point reads.
    return snapshot_->files[item.file].file->ReadBlock(item.id,item.block,!streaming_);
  }
  void Close(){
    snapshot_.reset();std::vector<BlockKeyOrder>().swap(next_);
    std::vector<std::size_t>().swap(order_);
    std::vector<PendingBlock>().swap(page_);
  }
  Result<bool> Fill(std::int64_t start,std::int64_t end){
    const BlockKeyOrder done{std::numeric_limits<std::int64_t>::max(),0};
    auto less=[](const PendingBlock& a,const PendingBlock& b){return a.key()<b.key();};
    auto defer=[&](const PendingBlock& item){
      auto& key=next_[item.file];
      key=std::min(key,item.key());
    };
    std::sort(order_.begin(),order_.end(),[&](auto a,auto b){return next_[a]<next_[b];});
    for(auto i:order_){
      const auto& run=snapshot_->files[i];
      const auto lower=next_[i];
      if(page_.size()==capacity_&&lower>page_.front().key())break;
      next_[i]=done;
      auto read=VisitSegmentBlocks(*run.file,run.info,snapshot_->ids,start,end,[&](SeriesId id,const BlockRef& block){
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
    std::erase_if(order_,[&](auto i){return next_[i]==done;});
    if(!order_.empty())streaming_=true;
    std::sort_heap(page_.begin(),page_.end(),less);
    std::reverse(page_.begin(),page_.end());
    return Result<bool>::Success(!page_.empty());
  }
 private:
  std::shared_ptr<const QuerySnapshot> snapshot_;
  std::vector<BlockKeyOrder> next_;
  std::size_t capacity_;
  bool streaming_=false;
  std::vector<std::size_t> order_;
  std::vector<PendingBlock> page_;
};
class MergeCursor final:public Cursor<DataPoint> {
 public:
  MergeCursor(QuerySources sources,std::int64_t start,std::int64_t end):
      start_(std::max(start,sources.cutoff)),end_(end),lease_(std::move(sources.lease)),pages_(sources),
      root_(std::move(sources.root)),decode_limit_(sources.decode_limit),claimed_(sources.decode_reserved),
      snapshot_(std::move(sources.snapshot)),local_(std::move(sources.memory)){
    positions_.resize(Views().size());
    for(auto& segment:sources.segments){Source source;source.segment=std::move(segment);
      sources_.push_back(std::move(source));}
    first_slot_=sources_.size();
  }
  Result<bool> Init(){
    for(std::size_t i=0;i<positions_.size();++i)PushMemory(i);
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
    if(RunFirst()){
      auto point=runs_.head();
      if(!runs_.Advance()){
        Close();return Output::Failure(ErrorCode::PersistenceError,"cannot read query scratch run");
      }
      return Output::Success(point);
    }
    if(!memory_.empty()&&(heap_.empty()||Later{}(heap_.top(),memory_.top()))){
      auto i=memory_.top().source;memory_.pop();
      auto point=At(Views()[i],positions_[i]++);
      PushMemory(i);
      return Output::Success(point);
    }
    if(heap_.empty()){Close();return Output::Success(std::nullopt);}
    auto entry=heap_.top();heap_.pop();
    auto point=*sources_[entry.source].current;
    auto next=sources_[entry.source].Advance(start_,end_);
    if(!next){Close();return Output::Failure(next.error().code,next.error().message);}
    if(next.value())Push(entry.source);
    else if(entry.source>=first_slot_)ReleaseSlot(entry.source);
    return Output::Success(point);
  }
  void Close() noexcept override {
    std::vector<Source>().swap(sources_);
    std::vector<std::size_t>().swap(free_);
    std::vector<std::size_t>().swap(positions_);
    std::vector<SeriesView>().swap(local_);snapshot_.reset();
    memory_={};heap_={};runs_.Close();pages_.Close();lease_.reset();
  }
 private:
  // Immutable prefixes are shared; each cursor owns only its positions.
  const std::vector<SeriesView>& Views()const{return snapshot_?snapshot_->memory:local_;}
  void PushMemory(std::size_t i){
    const auto& v=Views()[i];
    auto& pos=positions_[i];
    while(pos<v.size&&At(v,pos).timestamp<start_)++pos;
    if(pos<v.size&&At(v,pos).timestamp<end_){
      const auto& p=At(v,pos);
      memory_.push({p.timestamp,p.series_id,i});
    }
  }
  bool RunFirst()const{
    if(runs_.empty())return false;
    const auto& p=runs_.head();
    const BlockKeyOrder key{p.timestamp,p.series_id};
    return (memory_.empty()||key<BlockKeyOrder{memory_.top().time,memory_.top().id})&&
           (heap_.empty()||key<BlockKeyOrder{heap_.top().time,heap_.top().id});
  }
  bool CanPrecede(const PendingBlock& item)const{
    if(!runs_.empty()){
      const auto& p=runs_.head();
      if(item.key()>BlockKeyOrder{p.timestamp,p.series_id})return false;
    }
    return (memory_.empty()||item.key()<=BlockKeyOrder{memory_.top().time,memory_.top().id})&&
           (heap_.empty()||item.key()<=BlockKeyOrder{heap_.top().time,heap_.top().id});
  }
  // Charge the high water mark of reusable slots, never the number of
  // blocks already consumed. Reserve enough for one full block at all times.
  bool Fit(std::uint64_t live){
    constexpr auto slot_bytes=2*(sizeof(Source)+sizeof(Entry)+sizeof(std::size_t));
    static_assert(slot_bytes+256*sizeof(DataPoint)<=kMinimumDecodeBytes);
    auto slots=sources_.size()-first_slot_+(free_.empty()?1:0);
    auto need=slots*slot_bytes+std::max<std::uint64_t>(live,256*sizeof(DataPoint));
    if(need<=claimed_)return true;
    if(need>decode_limit_||!lease_->Reserve(need-claimed_,true))return false;
    claimed_=need;
    return true;
  }
  Result<bool> SpillActive(){
    // Only the suffix beginning at current is unread. Earlier points have
    // already been returned. Leave pinned memory sources out of the file.
    auto written=runs_.Add(root_,[&](auto emit){
      while(!heap_.empty()){
        auto slot=heap_.top().source;heap_.pop();
        if(slot<first_slot_)continue;
        auto& source=sources_[slot];
        if(!emit(*source.current))return false;
        auto next=source.Advance(start_,end_);
        if(!next)return false;
        if(next.value())Push(slot);else ReleaseSlot(slot);
      }
      return true;
    });
    if(!written)return Result<bool>::Failure(written.error().code,written.error().message);
    for(std::size_t i=0;i<first_slot_;++i)if(sources_[i].current)Push(i);
    lease_->spill->runs.fetch_add(1,std::memory_order_relaxed);
    lease_->spill->bytes.fetch_add(written.value(),std::memory_order_relaxed);
    return Result<bool>::Success(true);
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
      const auto live=buffer_bytes_+item.block.count*sizeof(DataPoint);
      if(!Fit(live)){
        auto spilled=SpillActive();
        if(!spilled)return spilled;
        continue; // Re-evaluate against the new run head before consuming the block.
      }
      pages_.pop();
      buffer_bytes_=live;
      std::size_t slot;
      if(free_.empty()){
        slot=sources_.size();sources_.emplace_back();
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
  std::filesystem::path root_;
  std::uint64_t decode_limit_,buffer_bytes_=0,claimed_=kMinimumDecodeBytes;
  QueryRuns runs_;
  std::shared_ptr<const QuerySnapshot> snapshot_;
  std::vector<SeriesView> local_;
  std::vector<std::size_t> positions_,free_;
  std::priority_queue<Entry,std::vector<Entry>,Later> heap_,memory_;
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
  void Close() noexcept override {if(scan_)scan_->Close();scan_.reset();std::vector<AggregateResult>().swap(output_);pending_.reset();}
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
    std::unordered_map<SeriesId,Accum> bucket;std::optional<std::int64_t> current;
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
    // Preserve the accumulation order within each series. Only order
    // finished output rows, once per bucket, rather than on every point.
    std::sort(output_.begin(),output_.end(),[](const auto& a,const auto& b){
      return a.series_id<b.series_id;
    });
    return Result<bool>::Success(true);
  }
  CursorPtr<DataPoint> scan_;std::int64_t start_,end_,window_;AggregateOperation operation_;
  std::optional<DataPoint> pending_;std::vector<AggregateResult> output_;std::size_t output_pos_=0;
};
// COUNT / MIN / MAX can combine full blocks from overlapping files in
// any order. SUM and AVG must keep the timestamp order of floating additions.
// Limit the working set to a strip of buckets. Very sparse or very fine
// windows stay on the streaming merge, never allocate the query's full grid.
class StripCursor final:public Cursor<AggregateResult> {
  struct Cell {std::uint64_t count=0;double value=0;};
  using Row=Result<std::optional<AggregateResult>>;
 public:
  static std::size_t Width(QuerySources& s,std::int64_t start,std::int64_t end,
                           std::int64_t window,AggregateOperation op){
    if(!s.snapshot||s.snapshot->files.empty()||s.snapshot->ids.empty()||
       op==AggregateOperation::Sum||op==AggregateOperation::Avg||start>=end)return 0;
    auto n=s.snapshot->ids.size();
    auto span=static_cast<std::uint64_t>(end)-static_cast<std::uint64_t>(start);
    const auto buckets=1+(span-1)/static_cast<std::uint64_t>(window);
    // Account for sorted IDs, cells and temporary bucket boundaries. Reuse
    // the space already reserved for the unused scan index page.
    auto bytes=s.page_capacity*sizeof(PendingBlock);
    if(bytes<=n*sizeof(SeriesId))return 0;
    auto width=std::min<std::uint64_t>({64,buckets,
        (bytes-n*sizeof(SeriesId))/(n*sizeof(Cell)+sizeof(std::int64_t))});
    if(!width||buckets>8*width)return 0;
    return width;
  }
  StripCursor(QuerySources s,std::int64_t start,std::int64_t end,std::int64_t window,
              AggregateOperation op,std::size_t width)
      :source_(std::move(s)),next_(start),end_(end),window_(window),op_(op),width_(width),
       ids_(source_.snapshot->ids.begin(),source_.snapshot->ids.end()){
    cells_.reserve(width_*ids_.size());bounds_.reserve(width_);
  }
  Row Next()override{
    if(fallback_)return fallback_->Next();
    for(;;){
      while(pos_<cells_.size()){
        const auto i=pos_++;
        const auto& c=cells_[i];
        if(!c.count)continue;
        const auto b=bounds_[i/ids_.size()];
        AggregateResult row{ids_[i%ids_.size()],b,BucketEndOf(b,end_,window_),c.count};
        if(op_!=AggregateOperation::Count)row.result=c.value;
        return Row::Success(row);
      }
      if(next_>=end_||!source_.snapshot){Close();return Row::Success(std::nullopt);}
      const auto first=next_;
      auto done=Fill();
      if(!done){Close();return Row::Failure(done.error().code,done.error().message);}
      if(!done.value()){
        // Non-finite values can make extrema order sensitive. Before any
        // output from this strip, resume at its original bucket boundary.
        ReleaseBuffers();
        auto scan=MakeScanCursor(std::move(source_),first,end_);
        if(!scan){Close();return Row::Failure(scan.error().code,scan.error().message);}
        fallback_=std::make_unique<BucketCursor>(std::move(scan.value()),first,end_,window_,op_);
        return fallback_->Next();
      }
    }
  }
  void Close() noexcept override{
    if(fallback_)fallback_->Close();
    fallback_.reset();ReleaseBuffers();source_={};next_=end_;
  }
 private:
  void ReleaseBuffers()noexcept{
    std::vector<Cell>().swap(cells_);std::vector<SeriesId>().swap(ids_);
    std::vector<std::int64_t>().swap(bounds_);pos_=0;
  }
  std::size_t Bucket(std::int64_t t)const{
    return (static_cast<std::uint64_t>(t)-static_cast<std::uint64_t>(bounds_.front()))/
           static_cast<std::uint64_t>(window_);
  }
  void Add(std::size_t col,std::int64_t t,std::uint64_t count,double value){
    auto& cell=cells_[Bucket(t)*ids_.size()+col];
    if(!cell.count)cell.value=value;
    else if(op_==AggregateOperation::Min)cell.value=std::min(cell.value,value);
    else if(op_==AggregateOperation::Max)cell.value=std::max(cell.value,value);
    cell.count+=count;
  }
  Result<bool> Fill(){
    bounds_.clear();pos_=0;
    while(bounds_.size()<width_&&next_<end_){
      bounds_.push_back(next_);next_=BucketEndOf(next_,end_,window_);
    }
    cells_.assign(bounds_.size()*ids_.size(),{});
    const auto low=std::max(source_.cutoff,bounds_.front());
    if(low>=next_)return Result<bool>::Success(true);
    const auto& snap=*source_.snapshot;
    const bool count=op_==AggregateOperation::Count;
    for(const auto& view:snap.memory){
      const auto col=std::lower_bound(ids_.begin(),ids_.end(),view.id)-ids_.begin();
      for(std::size_t i=0;i<view.size;++i){
        const auto& p=At(view,i);
        if(p.timestamp<low)continue;
        if(p.timestamp>=next_)break;
        if(!count&&!std::isfinite(p.value))return Result<bool>::Success(false);
        Add(col,p.timestamp,1,p.value);
      }
    }
    std::uint64_t hits=0;
    for(const auto& f:snap.files){
      if(f.info.max_timestamp<low||f.info.min_timestamp>=next_)continue;
      std::optional<Error> error;
      bool ordered=false;
      auto read=VisitSegmentBlocks(*f.file,f.info,snap.ids,low,next_,[&](SeriesId id,const BlockRef& b){
        if(error||ordered)return;
        if(!count&&!std::isfinite(b.sum)){ordered=true;return;}
        const auto col=std::lower_bound(ids_.begin(),ids_.end(),id)-ids_.begin();
        if(b.first>=low&&b.last<next_&&Bucket(b.first)==Bucket(b.last)){
          Add(col,b.first,b.count,op_==AggregateOperation::Min?b.min:b.max);
          ++hits;return;
        }
        auto points=f.file->ReadBlock(id,b,false);
        if(!points){error=points.error();return;}
        for(const auto& p:points.value())
          if(p.timestamp>=low&&p.timestamp<next_)Add(col,p.timestamp,1,p.value);
      });
      if(!read)return read;
      if(error)return Result<bool>::Failure(error->code,error->message);
      if(ordered)return Result<bool>::Success(false);
    }
    stats_hits.fetch_add(hits,std::memory_order_relaxed);
    return Result<bool>::Success(true);
  }
  QuerySources source_;
  std::int64_t next_,end_,window_;
  AggregateOperation op_;
  std::size_t width_,pos_=0;
  std::vector<SeriesId> ids_;
  std::vector<Cell> cells_;
  std::vector<std::int64_t> bounds_;
  CursorPtr<AggregateResult> fallback_;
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
  if(auto width=StripCursor::Width(sources,start,end,window_ms,operation)){
    return Result<CursorPtr<AggregateResult>>::Success(std::make_unique<StripCursor>(
        std::move(sources),start,end,window_ms,operation,width));
  }
  auto scan=MakeScanCursor(std::move(sources),start,end);
  if(!scan)return Result<CursorPtr<AggregateResult>>::Failure(scan.error().code,scan.error().message);
  return Result<CursorPtr<AggregateResult>>::Success(
      std::make_unique<BucketCursor>(std::move(scan.value()),start,end,window_ms,operation));
}
} // namespace tsdb::internal
