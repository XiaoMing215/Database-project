#include "segment_index.h"
#include <algorithm>
#include <atomic>
#include <bit>
#include <fcntl.h>
#include <fstream>
#include <list>
#include <map>
#include <unordered_map>
#include <unistd.h>

namespace tsdb::internal {
namespace {
using Bytes=std::vector<std::uint8_t>;
std::atomic<std::uint64_t> blocks_read{0};
bool Read(int fd,std::uint64_t offset,std::uint8_t* out,std::size_t size){
  std::size_t done=0;while(done<size){auto n=::pread(fd,out+done,size-done,static_cast<off_t>(offset+done));
    if(n<0&&errno==EINTR)continue;if(n<=0)return false;done+=static_cast<std::size_t>(n);}return true;}
bool Take(const Bytes& b,std::size_t& p,std::uint64_t& x,unsigned n){
  if(p>b.size()||n>b.size()-p)return false;x=0;
  for(unsigned i=0;i<n;++i)x|=std::uint64_t(b[p++])<<(8*i);return true;}
template<class T>Result<T> Corrupt(){return Result<T>::Failure(ErrorCode::CorruptLog,"invalid Segment index/block");}
// Block cache: decoded, validated data blocks keyed by (segment path, block offset).
// Bounded LRU so repeated queries do not re-read + re-decode the same blocks.
constexpr std::size_t kBlockCacheBytes = 64 * 1024 * 1024;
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
    std::size_t bytes=points->size()*sizeof(DataPoint);
    while(!lru_.empty()&&total_bytes_+bytes>kBlockCacheBytes){
      auto& back=lru_.back();auto it=map_.find(back);
      total_bytes_-=it->second.second->size()*sizeof(DataPoint);
      map_.erase(it);lru_.pop_back();
    }
    lru_.push_front(key);
    map_.emplace(key,std::make_pair(lru_.begin(),points));
    total_bytes_+=bytes;
  }
 private:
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
Result<std::vector<SegmentSeries>> LocateSegmentSeries(const std::filesystem::path& root,
    const SegmentInfo& info,const std::set<SeriesId>& ids,std::int64_t start,std::int64_t end,
    std::uint64_t metadata_limit){
  auto path=root/info.relative_path;int fd=::open(path.c_str(),O_RDONLY|O_CLOEXEC);
  if(fd<0)return Result<std::vector<SegmentSeries>>::Failure(ErrorCode::PersistenceError,"cannot open Segment");
  auto close=[&]{::close(fd);};
  std::error_code ec;auto size=std::filesystem::file_size(path,ec);
  if(ec||size<80||size>UINT32_MAX){close();return Corrupt<std::vector<SegmentSeries>>();}
  Bytes head(56),foot(24);if(!Read(fd,0,head.data(),head.size())||!Read(fd,size-24,foot.data(),foot.size())){
    close();return Corrupt<std::vector<SegmentSeries>>();}
  std::size_t p=0;std::uint64_t magic=0,format=0,shard=0,window=0,generation=0,count=0,dir=0,index=0;
  bool okay=Take(head,p,magic,8)&&Take(head,p,format,4)&&Take(head,p,shard,4)&&
      Take(head,p,window,8)&&Take(head,p,generation,8)&&Take(head,p,count,8)&&
      Take(head,p,dir,8)&&Take(head,p,index,8);
  p=0;std::uint64_t dir2=0,index2=0,hash=0;
  okay=okay&&Take(foot,p,dir2,8)&&Take(foot,p,index2,8)&&Take(foot,p,hash,8);
  (void)count;(void)hash;
  if(!okay||magic!=UINT64_C(0x31534d5354444254)||format!=1||shard!=info.shard||
     std::bit_cast<std::int64_t>(window)!=info.window||generation!=info.generation||
     dir!=dir2||index!=index2||dir<56||index<=dir||index>size-24){close();return Corrupt<std::vector<SegmentSeries>>();}
  if(size-dir-24>metadata_limit){close();return Result<std::vector<SegmentSeries>>::Failure(
      ErrorCode::ResourceExhausted,"Segment metadata exceeds query limit");}
  // Read the Series Directory first and prune segments that contain none of the
  // requested series, avoiding the (larger) Block Index read.
  Bytes dir_bytes(index-dir);if(!Read(fd,dir,dir_bytes.data(),dir_bytes.size())){close();return Corrupt<std::vector<SegmentSeries>>();}
  p=0;std::uint64_t nseries=0;if(!Take(dir_bytes,p,nseries,8)||nseries>(dir_bytes.size()-8)/24)
    {close();return Corrupt<std::vector<SegmentSeries>>();}
  std::map<SeriesId,std::pair<std::uint64_t,std::uint64_t>> directory;
  bool any_target=false;
  for(std::uint64_t i=0;i<nseries;++i){std::uint64_t id=0,first=0,n=0;
    if(!Take(dir_bytes,p,id,8)||!Take(dir_bytes,p,first,8)||!Take(dir_bytes,p,n,8)||
       !directory.emplace(id,std::make_pair(first,n)).second){close();return Corrupt<std::vector<SegmentSeries>>();}
    if(ids.contains(id))any_target=true;}
  if(p!=dir_bytes.size()){close();return Corrupt<std::vector<SegmentSeries>>();}
  if(!any_target){close();return Result<std::vector<SegmentSeries>>::Success({});}
  Bytes idx_bytes(size-24-index);if(!Read(fd,index,idx_bytes.data(),idx_bytes.size())){close();return Corrupt<std::vector<SegmentSeries>>();}
  close();
  p=0;std::uint64_t block_count=0;if(!Take(idx_bytes,p,block_count,8)||block_count>(idx_bytes.size()-8)/64)
    return Corrupt<std::vector<SegmentSeries>>();
  auto file=std::make_shared<SegmentFile>(path);
  if(!file->valid())return Result<std::vector<SegmentSeries>>::Failure(ErrorCode::PersistenceError,"cannot pin Segment");
  std::map<SeriesId,SegmentSeries> selected;
  for(std::uint64_t i=0;i<block_count;++i){std::uint64_t id=0,offset=0,n=0,first=0,last=0,sum=0,min=0,max=0;
    if(!Take(idx_bytes,p,id,8)||!Take(idx_bytes,p,offset,8)||!Take(idx_bytes,p,n,8)||
       !Take(idx_bytes,p,first,8)||!Take(idx_bytes,p,last,8)||!Take(idx_bytes,p,sum,8)||
       !Take(idx_bytes,p,min,8)||!Take(idx_bytes,p,max,8))return Corrupt<std::vector<SegmentSeries>>();
    auto found=directory.find(id);if(found==directory.end()||i<found->second.first||
       i>=found->second.first+found->second.second||n==0||n>256||offset>dir||n>(dir-offset)/16)
      return Corrupt<std::vector<SegmentSeries>>();
    auto first_time=std::bit_cast<std::int64_t>(first),last_time=std::bit_cast<std::int64_t>(last);
    if(ids.contains(id)&&last_time>=start&&first_time<end){auto& series=selected[id];
      series.id=id;series.file=file;series.blocks.push_back({offset,n,first_time,last_time,
        std::bit_cast<double>(sum),std::bit_cast<double>(min),std::bit_cast<double>(max)});}
  }
  if(p!=idx_bytes.size())return Corrupt<std::vector<SegmentSeries>>();
  std::vector<SegmentSeries> result;for(auto& [id,series]:selected){(void)id;result.push_back(std::move(series));}
  return Result<std::vector<SegmentSeries>>::Success(std::move(result));
}
SegmentFile::SegmentFile(std::filesystem::path path):path_(std::move(path)){
  int fd=::open(path_.c_str(),O_RDONLY|O_CLOEXEC);
  valid_=fd>=0;
  if(fd>=0)::close(fd);
}
SegmentFile::~SegmentFile()=default;
Result<std::vector<DataPoint>> SegmentFile::ReadBlock(SeriesId id,const BlockRef& block) const {
  BlockKey key{path_.generic_string(),block.offset};
  if(auto cached=GlobalBlockCache().Get(key))
    return Result<std::vector<DataPoint>>::Success(*cached);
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
    if(i==0)min=max=value;sum+=value;min=std::min(min,value);max=std::max(max,value);
    points.push_back({id,time,value});previous=time;
  }
  if(std::bit_cast<std::uint64_t>(sum)!=std::bit_cast<std::uint64_t>(block.sum)||
     std::bit_cast<std::uint64_t>(min)!=std::bit_cast<std::uint64_t>(block.min)||
     std::bit_cast<std::uint64_t>(max)!=std::bit_cast<std::uint64_t>(block.max))
    return Corrupt<std::vector<DataPoint>>();
  GlobalBlockCache().Put(key,std::make_shared<const std::vector<DataPoint>>(points));
  return Result<std::vector<DataPoint>>::Success(std::move(points));
}
std::uint64_t ReadBlocks() noexcept {return blocks_read.load(std::memory_order_relaxed);}
} // namespace tsdb::internal
