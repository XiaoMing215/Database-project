#include "segment_index.h"
#include <algorithm>
#include <atomic>
#include <bit>
#include <fcntl.h>
#include <fstream>
#include <list>
#include <mutex>
#include <unordered_map>
#include <unistd.h>

namespace tsdb::internal {
namespace {
using Bytes=std::vector<std::uint8_t>;
std::atomic<std::uint64_t> blocks_read{0};
bool Read(int fd,std::uint64_t offset,std::uint8_t* out,std::size_t size){
  std::size_t done=0;while(done<size){auto n=::pread(fd,out+done,size-done,static_cast<off_t>(offset+done));
    if(n<0&&errno==EINTR)continue;
    if(n<=0)return false;
    done+=static_cast<std::size_t>(n);
  }
  return true;
}
bool Take(const Bytes& b,std::size_t& p,std::uint64_t& x,unsigned n){
  if(p>b.size()||n>b.size()-p)return false;
  x=0;
  for(unsigned i=0;i<n;++i)x|=std::uint64_t(b[p++])<<(8*i);
  return true;
}
template<class T>Result<T> Corrupt(){return Result<T>::Failure(ErrorCode::CorruptLog,"invalid Segment index/block");}
// Block cache: decoded, validated data blocks keyed by (segment path, block offset).
// Bounded LRU so repeated queries do not re-read + re-decode the same blocks.
constexpr std::size_t kBlockCacheBytes = 32 * 1024 * 1024;
struct BlockKey { std::string path; std::uint64_t offset; };
struct BlockKeyEqual { bool operator()(const BlockKey& a,const BlockKey& b) const {
  return a.path==b.path&&a.offset==b.offset; } };
struct BlockKeyHash { std::size_t operator()(const BlockKey& k) const {
  return std::hash<std::string>{}(k.path) ^ (std::hash<std::uint64_t>{}(k.offset)<<1); } };
class BlockCache {
 public:
  std::shared_ptr<const std::vector<DataPoint>> Get(const BlockKey& key) {
    std::lock_guard lock(mutex_);
    auto it=map_.find(key);
    if(it==map_.end())return nullptr;
    lru_.splice(lru_.begin(),lru_,it->second.first);
    return it->second.second;
  }
  void Put(const BlockKey& key,std::shared_ptr<const std::vector<DataPoint>> points) {
    std::lock_guard lock(mutex_);
    if(map_.contains(key))return;
    const auto bytes=Charge(key,*points);
    if(bytes>kBlockCacheBytes)return;
    while(!lru_.empty()&&total_bytes_+bytes>kBlockCacheBytes){
      auto& back=lru_.back();auto it=map_.find(back);
      total_bytes_-=Charge(back,*it->second.second);
      map_.erase(it);lru_.pop_back();
    }
    lru_.push_front(key);
    map_.emplace(key,std::make_pair(lru_.begin(),points));
    total_bytes_+=bytes;
  }
 private:
  static std::size_t Charge(const BlockKey& key,const std::vector<DataPoint>& points){
    // Each entry owns two path keys, two container nodes and a shared vector.
    // Tiny blocks used to consume orders of magnitude more than their payload.
    return points.capacity()*sizeof(DataPoint)+2*(sizeof(BlockKey)+key.path.size()+1)+
        sizeof(points)+128;
  }
  using Map=std::unordered_map<BlockKey,
      std::pair<std::list<BlockKey>::iterator,std::shared_ptr<const std::vector<DataPoint>>>,
      BlockKeyHash,BlockKeyEqual>;
  std::mutex mutex_;
  std::list<BlockKey> lru_;
  Map map_;
  std::size_t total_bytes_=0;
};
BlockCache& GlobalBlockCache(){static BlockCache cache;return cache;}
} // namespace
// Directory entries and block entries are both ordered by series in v1.
// Walk them in lockstep. A wide query only holds two small read buffers.
Result<bool> VisitSegmentBlocks(const SegmentFile& file,const SegmentInfo& info,
    const std::set<SeriesId>& ids,std::int64_t start,std::int64_t end,
    const BlockVisitor& visit){
  int fd=::open(file.path().c_str(),O_RDONLY|O_CLOEXEC);
  if(fd<0)return Result<bool>::Failure(ErrorCode::PersistenceError,"cannot open Segment");
  struct Guard{int fd;~Guard(){::close(fd);}} guard{fd};
  std::error_code ec;const auto size=std::filesystem::file_size(file.path(),ec);
  if(ec||size<96||size>UINT32_MAX)return Corrupt<bool>();
  Bytes head(56),foot(24);
  if(!Read(fd,0,head.data(),56)||!Read(fd,size-24,foot.data(),24))return Corrupt<bool>();
  std::size_t p=0;
  std::uint64_t magic,format,shard,window,generation,count,dir,index,dir2,index2;
  if(!Take(head,p,magic,8)||!Take(head,p,format,4)||!Take(head,p,shard,4)||
     !Take(head,p,window,8)||!Take(head,p,generation,8)||!Take(head,p,count,8)||
     !Take(head,p,dir,8)||!Take(head,p,index,8))return Corrupt<bool>();
  p=0;
  if(!Take(foot,p,dir2,8)||!Take(foot,p,index2,8)||
     magic!=UINT64_C(0x31534d5354444254)||format!=1||shard!=info.shard||
     std::bit_cast<std::int64_t>(window)!=info.window||generation!=info.generation||
     dir!=dir2||index!=index2||dir<56||dir>size-40||index<dir+8||index>size-32)
    return Corrupt<bool>();
  Bytes lengths(16);
  if(!Read(fd,dir,lengths.data(),8)||!Read(fd,index,lengths.data()+8,8))return Corrupt<bool>();
  p=0;
  std::uint64_t series_count,blocks;
  if(!Take(lengths,p,series_count,8)||!Take(lengths,p,blocks,8)||
     (index-dir-8)%24||series_count!=(index-dir-8)/24||
     (size-32-index)%64||blocks!=(size-32-index)/64)return Corrupt<bool>();
  constexpr std::size_t chunk=kIndexScratchBytes/2;
  static_assert(chunk%24==0&&chunk%64==0);
  Bytes dirs(std::min<std::uint64_t>(chunk,series_count*24));
  Bytes indexes(std::min<std::uint64_t>(chunk,blocks*64));
  std::uint64_t next=0,previous=0,base=0,loaded=0;
  std::size_t d=0;
  for(std::uint64_t row=0;row<series_count;++row){
    if(row%(chunk/24)==0){
      d=0;
      if(!Read(fd,dir+8+24*row,dirs.data(),std::min<std::uint64_t>(chunk,(series_count-row)*24)))
        return Corrupt<bool>();
    }
    std::uint64_t id,first,n;
    if(!Take(dirs,d,id,8)||!Take(dirs,d,first,8)||!Take(dirs,d,n,8)||
       (row&&id<=previous)||first!=next||!n||n>blocks-next)return Corrupt<bool>();
    previous=id;
    next+=n;
    if(!ids.contains(id))continue;
    for(auto i=first;i<next;++i){
      if(i>=loaded){
        auto len=std::min<std::uint64_t>(chunk,(blocks-i)*64);
        if(!Read(fd,index+8+i*64,indexes.data(),len))return Corrupt<bool>();
        base=i;loaded=i+len/64;
      }
      std::size_t b=(i-base)*64;
      std::uint64_t owner,offset,points,lo,hi,sum,min,max;
      if(!Take(indexes,b,owner,8)||!Take(indexes,b,offset,8)||!Take(indexes,b,points,8)||
         !Take(indexes,b,lo,8)||!Take(indexes,b,hi,8)||!Take(indexes,b,sum,8)||
         !Take(indexes,b,min,8)||!Take(indexes,b,max,8)||owner!=id||
         !points||points>256||offset<56||offset>dir||points>(dir-offset)/16)return Corrupt<bool>();
      auto low=std::bit_cast<std::int64_t>(lo),high=std::bit_cast<std::int64_t>(hi);
      if(low>high)return Corrupt<bool>();
      if(high>=start&&low<end)visit(id,{offset,points,low,high,std::bit_cast<double>(sum),
          std::bit_cast<double>(min),std::bit_cast<double>(max)});
    }
  }
  if(next!=blocks)return Corrupt<bool>();
  return Result<bool>::Success(true);
}
Result<std::vector<SegmentSeries>> LocateSegmentSeries(const std::filesystem::path& root,
    const SegmentInfo& info,const std::set<SeriesId>& ids,std::int64_t start,std::int64_t end,
    std::uint64_t metadata_limit){
  using ResultType=Result<std::vector<SegmentSeries>>;
  auto file=std::make_shared<SegmentFile>(root/info.relative_path);
  if(!file->valid())return ResultType::Failure(ErrorCode::PersistenceError,"cannot pin Segment");
  std::vector<SegmentSeries> result;
  bool overflow=false;
  auto read=VisitSegmentBlocks(*file,info,ids,start,end,[&](SeriesId id,const BlockRef& block){
    if(overflow)return;
    bool fresh=result.empty()||result.back().id!=id;
    auto bytes=sizeof(BlockRef)+(fresh?sizeof(SegmentSeries):0);
    if(bytes>metadata_limit){overflow=true;return;}
    metadata_limit-=bytes;
    if(fresh)result.push_back({id,file,{}});
    result.back().blocks.push_back(block);
  });
  if(!read)return ResultType::Failure(read.error().code,read.error().message);
  if(overflow)return ResultType::Failure(ErrorCode::ResourceExhausted,"query source memory limit exceeded");
  return ResultType::Success(std::move(result));
}
SegmentFile::SegmentFile(std::filesystem::path path):path_(std::move(path)){
  int fd=::open(path_.c_str(),O_RDONLY|O_CLOEXEC);
  valid_=fd>=0;
  if(fd>=0)::close(fd);
}
SegmentFile::~SegmentFile()=default;
Result<std::vector<DataPoint>> SegmentFile::ReadBlock(SeriesId id,const BlockRef& block,
                                                      bool use_cache) const {
  BlockKey key;
  if(use_cache){
    key={path_.generic_string(),block.offset};
    if(auto cached=GlobalBlockCache().Get(key))
      return Result<std::vector<DataPoint>>::Success(*cached);
  }
  blocks_read.fetch_add(1,std::memory_order_relaxed);
  int fd=::open(path_.c_str(),O_RDONLY|O_CLOEXEC);
  if(fd<0)return Result<std::vector<DataPoint>>::Failure(ErrorCode::PersistenceError,"Segment open failed");
  Bytes raw(block.count*16);bool okay=Read(fd,block.offset,raw.data(),raw.size());
  if(::close(fd)!=0)okay=false;
  if(!okay)return Result<std::vector<DataPoint>>::Failure(ErrorCode::PersistenceError,"Segment block read failed");
  std::vector<DataPoint> points;points.reserve(block.count);std::size_t p=0;
  double sum=0,min=0,max=0;std::int64_t previous=0;
  for(std::uint64_t i=0;i<block.count;++i){std::uint64_t t=0,v=0;
    if(!Take(raw,p,t,8)||!Take(raw,p,v,8))return Corrupt<std::vector<DataPoint>>();
    auto time=std::bit_cast<std::int64_t>(t);auto value=std::bit_cast<double>(v);
    if((i&&time<=previous)||(i==0&&time!=block.first)||(i==block.count-1&&time!=block.last))
      return Corrupt<std::vector<DataPoint>>();
    if(i==0)min=max=value;
    sum+=value;min=std::min(min,value);max=std::max(max,value);
    points.push_back({id,time,value});previous=time;
  }
  if(std::bit_cast<std::uint64_t>(sum)!=std::bit_cast<std::uint64_t>(block.sum)||
     std::bit_cast<std::uint64_t>(min)!=std::bit_cast<std::uint64_t>(block.min)||
     std::bit_cast<std::uint64_t>(max)!=std::bit_cast<std::uint64_t>(block.max))
    return Corrupt<std::vector<DataPoint>>();
  if(use_cache)GlobalBlockCache().Put(key,std::make_shared<const std::vector<DataPoint>>(points));
  return Result<std::vector<DataPoint>>::Success(std::move(points));
}
std::uint64_t ReadBlocks() noexcept {return blocks_read.load(std::memory_order_relaxed);}
} // namespace tsdb::internal
