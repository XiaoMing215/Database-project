#include "segment.h"
#include <algorithm>
#include <array>
#include <bit>
#include <cerrno>
#include <fcntl.h>
#include <fstream>
#include <map>
#include <tuple>
#include <cstdint>
#include <cstdlib>
#include <string_view>
#include <unistd.h>

namespace tsdb::internal {
namespace {
using Bytes=std::vector<std::uint8_t>;
constexpr std::uint64_t kMaxIndexBytes=64*1024*1024;
void Add(Bytes& b,std::uint64_t x,unsigned n) { for(unsigned i=0;i<n;++i)b.push_back(static_cast<std::uint8_t>(x>>(8*i))); }
bool Take(const Bytes& b,std::size_t& p,std::uint64_t& x,unsigned n) {
  if(p>b.size()||n>b.size()-p)return false;
  x=0; for(unsigned i=0;i<n;++i)x|=std::uint64_t(b[p++])<<(8*i); return true;
}
std::uint64_t Hash(const std::uint8_t* bytes,std::size_t size,
                   std::uint64_t h=UINT64_C(14695981039346656037)) {
  for(std::size_t i=0;i<size;++i){h^=bytes[i];h*=UINT64_C(1099511628211);}return h;
}
bool WriteAll(int fd,const Bytes& b) {
  std::size_t p=0;while(p<b.size()) {auto n=::write(fd,b.data()+p,b.size()-p);
    if(n<0&&errno==EINTR)continue;
    if(n<=0)return false;
    p+=static_cast<std::size_t>(n);
  }
  return true;
}
bool SyncDirectory(const std::filesystem::path& path) {
  int fd=::open(path.c_str(),O_RDONLY|O_DIRECTORY|O_CLOEXEC);if(fd<0)return false;
  bool okay=::fsync(fd)==0;if(::close(fd)!=0)okay=false;return okay;
}
} // namespace
std::int64_t WindowId(std::int64_t t,std::int64_t size) noexcept {
  auto q=t/size;return (t<0&&t%size!=0)?q-1:q;
}
Result<SegmentInfo> WriteSegment(const std::filesystem::path& root,Config config,
    std::uint32_t shard,std::int64_t window,CommitVersion generation,std::vector<DataPoint> points,std::size_t part) {
  if(config.window_ms<=0||shard>=config.shard_count||points.empty())
    return Result<SegmentInfo>::Failure(ErrorCode::InvalidArgument,"invalid Segment arguments");
  for(const auto& p:points)if(ShardForSeries(p.series_id,config)!=shard||WindowId(p.timestamp,config.window_ms)!=window)
    return Result<SegmentInfo>::Failure(ErrorCode::InvalidArgument,"point outside Segment shard/window");
  std::sort(points.begin(),points.end(),[](const auto& a,const auto& b){
    return std::tie(a.series_id,a.timestamp)<std::tie(b.series_id,b.timestamp);});
  for(std::size_t i=1;i<points.size();++i)if(points[i].series_id==points[i-1].series_id&&
      points[i].timestamp<=points[i-1].timestamp)
    return Result<SegmentInfo>::Failure(ErrorCode::InvalidArgument,"Segment timestamp order");
  auto limits=std::minmax_element(points.begin(),points.end(),[](const auto& a,const auto& b){
    return a.timestamp<b.timestamp;});
  Bytes b;
  // Reserve the payload and metadata in one allocation, avoiding a second
  // payload-sized allocation when the encoder appends the indexes.
  std::size_t series_count=0,block_count=0;
  for(std::size_t i=0;i<points.size();){
    const auto start=i++;
    while(i<points.size()&&points[i].series_id==points[start].series_id)++i;
    ++series_count;
    block_count+=(i-start+255)/256;
  }
  // Directory and index each start with an eight-byte count. Match
  // both the reader's metadata cap and its 32-bit whole-file bound.
  const auto index_bytes=16+24*series_count+64*block_count;
  if(index_bytes>kMaxIndexBytes||points.size()>(UINT32_MAX-80-index_bytes)/16)
    return Result<SegmentInfo>::Failure(ErrorCode::ResourceExhausted,"Segment would exceed read limits");
  b.reserve(80+16*points.size()+index_bytes);
  Add(b,UINT64_C(0x31534d5354444254),8); // TB DTSMS1, format v1
  Add(b,1,4);Add(b,shard,4);Add(b,std::bit_cast<std::uint64_t>(window),8);
  Add(b,generation,8);Add(b,points.size(),8);
  auto directory_offset_slot=b.size();Add(b,0,8);auto index_offset_slot=b.size();Add(b,0,8);
  struct Index{std::uint64_t id,offset,count;std::int64_t first,last;double sum,min,max;};
  std::vector<Index> indexes;
  indexes.reserve(block_count);
  for(std::size_t i=0;i<points.size();) {
    std::size_t j=i+1;while(j<points.size()&&points[j].series_id==points[i].series_id&&j-i<256)++j;
    Index index{points[i].series_id,b.size(),j-i,points[i].timestamp,points[j-1].timestamp,0,
                points[i].value,points[i].value};
    for(std::size_t k=i;k<j;++k) {
      Add(b,std::bit_cast<std::uint64_t>(points[k].timestamp),8);
      Add(b,std::bit_cast<std::uint64_t>(points[k].value),8);
      index.sum+=points[k].value;index.min=std::min(index.min,points[k].value);
      index.max=std::max(index.max,points[k].value);
    }
    indexes.push_back(index);i=j;
  }
  auto directory_offset=b.size();
  std::map<SeriesId,std::pair<std::uint64_t,std::uint64_t>> directory;
  for(std::size_t i=0;i<indexes.size();++i){auto& d=directory[indexes[i].id];if(d.second==0)d.first=i;++d.second;}
  Add(b,directory.size(),8);
  for(const auto& [id,range]:directory){Add(b,id,8);Add(b,range.first,8);Add(b,range.second,8);}
  auto index_offset=b.size();Add(b,indexes.size(),8);
  for(const auto& x:indexes) {
    Add(b,x.id,8);Add(b,x.offset,8);Add(b,x.count,8);
    Add(b,std::bit_cast<std::uint64_t>(x.first),8);Add(b,std::bit_cast<std::uint64_t>(x.last),8);
    Add(b,std::bit_cast<std::uint64_t>(x.sum),8);Add(b,std::bit_cast<std::uint64_t>(x.min),8);
    Add(b,std::bit_cast<std::uint64_t>(x.max),8);
  }
  for(unsigned i=0;i<8;++i){b[directory_offset_slot+i]=directory_offset>>(8*i);b[index_offset_slot+i]=index_offset>>(8*i);}
  Add(b,directory_offset,8);Add(b,index_offset,8);Add(b,Hash(b.data(),b.size()),8);
  auto relative=std::filesystem::path("shard-"+std::to_string(shard))/
      ("window-"+std::to_string(window))/("segment-"+std::to_string(generation)+"-"+std::to_string(part)+".tsm");
  auto path=root/relative;std::error_code ec;
  std::filesystem::create_directories(path.parent_path(),ec);
  if(ec)return Result<SegmentInfo>::Failure(ErrorCode::PersistenceError,ec.message());
  auto temporary=path;temporary+=".tmp";
  int fd=::open(temporary.c_str(),O_WRONLY|O_CREAT|O_EXCL|O_CLOEXEC,0644);
  if(fd<0)return Result<SegmentInfo>::Failure(ErrorCode::PersistenceError,"cannot create Segment temp");
  bool okay=WriteAll(fd,b)&&::fsync(fd)==0;if(::close(fd)!=0)okay=false;
  if(!okay||::rename(temporary.c_str(),path.c_str())!=0||!SyncDirectory(path.parent_path())||
      !SyncDirectory(path.parent_path().parent_path())) {
    ::unlink(temporary.c_str());return Result<SegmentInfo>::Failure(ErrorCode::PersistenceError,"Segment publish failed");
  }
  return Result<SegmentInfo>::Success({relative,shard,window,generation,limits.first->timestamp,limits.second->timestamp});
}
SegmentWriter::SegmentWriter(const std::filesystem::path& root, Config config,
    std::uint32_t shard, std::int64_t window, CommitVersion generation,
    std::uint64_t point_hint)
    : root_(root), config_(config), shard_(shard), window_(window), generation_(generation),
      limit_(config.maintenance_point_bytes / sizeof(DataPoint)),
      reserve_(std::min<std::uint64_t>(limit_, point_hint)) {}

bool SegmentWriter::Emit() {
  auto result=WriteSegment(root_,config_,shard_,window_,generation_,
                           std::move(points_),parts_.size());
  if(!result){error_=result.error();return false;}
  parts_.push_back(std::move(result.value()));
  const char* event=std::getenv("TSDB_CRASH_AT");
  if(event&&std::string_view(event)=="after_segment_part")::_exit(77);
  points_.clear();
  return true;
}

Result<std::vector<SegmentInfo>> SegmentWriter::Finish() {
  using Output=Result<std::vector<SegmentInfo>>;
  if(!error_&&!points_.empty())Emit();
  if(error_)return Output::Failure(error_->code,error_->message);
  return Output::Success(std::move(parts_));
}

Result<SegmentSummary> ScanSegment(const std::filesystem::path& root,const SegmentInfo& info,
    const std::function<bool(const DataPoint&)>& visit) {
  auto corrupt=[] {return Result<SegmentSummary>::Failure(ErrorCode::CorruptLog,"invalid Segment");};
  auto path=root/info.relative_path;
  std::error_code ec;auto size=std::filesystem::file_size(path,ec);
  if(ec||size<80||size>UINT32_MAX)return corrupt();
  std::ifstream in(path,std::ios::binary);
  if(!in)return Result<SegmentSummary>::Failure(ErrorCode::PersistenceError,"cannot open Segment");
  auto read_at=[&](std::uint64_t offset,std::uint8_t* out,std::size_t length){
    in.clear();in.seekg(static_cast<std::streamoff>(offset));
    if(!in)return false;
    in.read(reinterpret_cast<char*>(out),static_cast<std::streamsize>(length));
    return static_cast<bool>(in);
  };
  Bytes header(56),footer(24);
  if(!read_at(0,header.data(),header.size())||!read_at(size-24,footer.data(),footer.size()))return corrupt();
  std::size_t p=0;std::uint64_t magic=0,format=0,shard=0,window=0,generation=0,count=0,dir=0,index=0;
  if(!Take(header,p,magic,8)||!Take(header,p,format,4)||!Take(header,p,shard,4)||!Take(header,p,window,8)||
      !Take(header,p,generation,8)||!Take(header,p,count,8)||!Take(header,p,dir,8)||!Take(header,p,index,8))return corrupt();
  if(magic!=UINT64_C(0x31534d5354444254)||format!=1||shard!=info.shard||
     std::bit_cast<std::int64_t>(window)!=info.window||generation!=info.generation||
     dir<p||index<=dir||index>size-24)return corrupt();
  std::size_t f=0;std::uint64_t dir2=0,index2=0,hash=0;
  if(!Take(footer,f,dir2,8)||!Take(footer,f,index2,8)||!Take(footer,f,hash,8)||dir!=dir2||index!=index2)return corrupt();
  std::array<std::uint8_t,64*1024> chunk{};
  std::uint64_t computed=UINT64_C(14695981039346656037);
  for(std::uint64_t offset=0;offset<size-8;){
    auto length=static_cast<std::size_t>(std::min<std::uint64_t>(chunk.size(),size-8-offset));
    if(!read_at(offset,chunk.data(),length))return corrupt();
    computed=Hash(chunk.data(),length,computed);offset+=length;
  }
  if(computed!=hash)return corrupt();
  if(size-dir-24>kMaxIndexBytes)
    return Result<SegmentSummary>::Failure(ErrorCode::ResourceExhausted,"Segment index exceeds scan limit");
  Bytes metadata(size-dir-24);
  if(!read_at(dir,metadata.data(),metadata.size()))return corrupt();
  std::size_t d=0;std::uint64_t series_count=0;
  if(index-dir<8||!Take(metadata,d,series_count,8)||series_count>(index-dir-d)/24)return corrupt();
  std::map<SeriesId,std::pair<std::uint64_t,std::uint64_t>> directory;
  for(std::uint64_t i=0;i<series_count;++i){std::uint64_t id=0,first=0,n=0;
    if(!Take(metadata,d,id,8)||!Take(metadata,d,first,8)||!Take(metadata,d,n,8)||!directory.emplace(id,std::make_pair(first,n)).second)return corrupt();}
  if(d!=index-dir)return corrupt();
  std::size_t x=index-dir;std::uint64_t blocks=0;
  if(!Take(metadata,x,blocks,8)||blocks>(metadata.size()-x)/64)return corrupt();
  SegmentSummary summary;
  Bytes raw(256*16);
  for(std::uint64_t i=0;i<blocks;++i){std::uint64_t id=0,offset=0,n=0,first=0,last=0,sum=0,min=0,max=0;
    if(!Take(metadata,x,id,8)||!Take(metadata,x,offset,8)||!Take(metadata,x,n,8)||!Take(metadata,x,first,8)||
       !Take(metadata,x,last,8)||!Take(metadata,x,sum,8)||!Take(metadata,x,min,8)||!Take(metadata,x,max,8))return corrupt();
    (void)sum;(void)min;(void)max;
    auto found=directory.find(id);if(found==directory.end()||i<found->second.first||
       i>=found->second.first+found->second.second||n==0||n>256||offset>dir||n>(dir-offset)/16)return corrupt();
    if(!read_at(offset,raw.data(),n*16))return corrupt();
    std::size_t q=0;std::int64_t previous=0;
    for(std::uint64_t j=0;j<n;++j){std::uint64_t t=0,v=0;if(!Take(raw,q,t,8)||!Take(raw,q,v,8))return corrupt();
      auto time=std::bit_cast<std::int64_t>(t);if((j&&time<=previous)||
         (j==0&&t!=first)||(j==n-1&&t!=last))return corrupt();
      DataPoint point{id,time,std::bit_cast<double>(v)};
      if(!visit(point))return corrupt();
      summary.min_timestamp=std::min(summary.min_timestamp,time);
      summary.max_timestamp=std::max(summary.max_timestamp,time);
      ++summary.count;previous=time;}
  }
  if(x!=metadata.size()||summary.count!=count)return corrupt();
  return Result<SegmentSummary>::Success(summary);
}
Result<SegmentSummary> ValidateSegment(const std::filesystem::path& root,const SegmentInfo& info) {
  // Header/footer/full-file hash/index structure validation WITHOUT reading
  // data blocks or visiting points. Used at open to detect corruption cheaply;
  // per-point order is still checked on read by ScanSegment/ReadBlock.
  auto corrupt=[] {return Result<SegmentSummary>::Failure(ErrorCode::CorruptLog,"invalid Segment");};
  auto path=root/info.relative_path;
  std::error_code ec;auto size=std::filesystem::file_size(path,ec);
  if(ec||size<80||size>UINT32_MAX)return corrupt();
  std::ifstream in(path,std::ios::binary);
  if(!in)return Result<SegmentSummary>::Failure(ErrorCode::PersistenceError,"cannot open Segment");
  auto read_at=[&](std::uint64_t offset,std::uint8_t* out,std::size_t length){
    in.clear();in.seekg(static_cast<std::streamoff>(offset));
    if(!in)return false;
    in.read(reinterpret_cast<char*>(out),static_cast<std::streamsize>(length));
    return static_cast<bool>(in);
  };
  Bytes header(56),footer(24);
  if(!read_at(0,header.data(),header.size())||!read_at(size-24,footer.data(),footer.size()))return corrupt();
  std::size_t p=0;std::uint64_t magic=0,format=0,shard=0,window=0,generation=0,count=0,dir=0,index=0;
  if(!Take(header,p,magic,8)||!Take(header,p,format,4)||!Take(header,p,shard,4)||!Take(header,p,window,8)||
      !Take(header,p,generation,8)||!Take(header,p,count,8)||!Take(header,p,dir,8)||!Take(header,p,index,8))return corrupt();
  if(magic!=UINT64_C(0x31534d5354444254)||format!=1||shard!=info.shard||
     std::bit_cast<std::int64_t>(window)!=info.window||generation!=info.generation||
     dir<p||index<=dir||index>size-24)return corrupt();
  std::size_t f=0;std::uint64_t dir2=0,index2=0,hash=0;
  if(!Take(footer,f,dir2,8)||!Take(footer,f,index2,8)||!Take(footer,f,hash,8)||dir!=dir2||index!=index2)return corrupt();
  std::array<std::uint8_t,64*1024> chunk{};
  std::uint64_t computed=UINT64_C(14695981039346656037);
  for(std::uint64_t offset=0;offset<size-8;){
    auto length=static_cast<std::size_t>(std::min<std::uint64_t>(chunk.size(),size-8-offset));
    if(!read_at(offset,chunk.data(),length))return corrupt();
    computed=Hash(chunk.data(),length,computed);offset+=length;
  }
  if(computed!=hash)return corrupt();
  if(size-dir-24>kMaxIndexBytes)
    return Result<SegmentSummary>::Failure(ErrorCode::ResourceExhausted,"Segment index exceeds scan limit");
  Bytes metadata(size-dir-24);
  if(!read_at(dir,metadata.data(),metadata.size()))return corrupt();
  std::size_t d=0;std::uint64_t series_count=0;
  if(index-dir<8||!Take(metadata,d,series_count,8)||series_count>(index-dir-d)/24)return corrupt();
  std::map<SeriesId,std::pair<std::uint64_t,std::uint64_t>> directory;
  for(std::uint64_t i=0;i<series_count;++i){std::uint64_t id=0,first=0,n=0;
    if(!Take(metadata,d,id,8)||!Take(metadata,d,first,8)||!Take(metadata,d,n,8)||!directory.emplace(id,std::make_pair(first,n)).second)return corrupt();}
  if(d!=index-dir)return corrupt();
  std::size_t x=index-dir;std::uint64_t blocks=0;
  if(!Take(metadata,x,blocks,8)||blocks>(metadata.size()-x)/64)return corrupt();
  SegmentSummary summary;
  for(std::uint64_t i=0;i<blocks;++i){std::uint64_t id=0,offset=0,n=0,first=0,last=0,sum=0,min=0,max=0;
    if(!Take(metadata,x,id,8)||!Take(metadata,x,offset,8)||!Take(metadata,x,n,8)||!Take(metadata,x,first,8)||
       !Take(metadata,x,last,8)||!Take(metadata,x,sum,8)||!Take(metadata,x,min,8)||!Take(metadata,x,max,8))return corrupt();
    (void)sum;(void)min;(void)max;(void)last;
    auto found=directory.find(id);if(found==directory.end()||i<found->second.first||
       i>=found->second.first+found->second.second||n==0||n>256||offset>dir||n>(dir-offset)/16)return corrupt();
    summary.min_timestamp=std::min(summary.min_timestamp,std::bit_cast<std::int64_t>(first));
    summary.max_timestamp=std::max(summary.max_timestamp,std::bit_cast<std::int64_t>(last));
    summary.count+=n;
  }
  if(x!=metadata.size()||summary.count!=count)return corrupt();
  return Result<SegmentSummary>::Success(summary);
}
Result<std::vector<DataPoint>> ReadSegment(const std::filesystem::path& root,const SegmentInfo& info) {
  std::vector<DataPoint> points;
  auto scanned=ScanSegment(root,info,[&](const DataPoint& point){points.push_back(point);return true;});
  if(!scanned)return Result<std::vector<DataPoint>>::Failure(scanned.error().code,scanned.error().message);
  return Result<std::vector<DataPoint>>::Success(std::move(points));
}
} // namespace tsdb::internal
