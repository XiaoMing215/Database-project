#include "manifest.h"
#include <algorithm>
#include <charconv>
#include <fcntl.h>
#include <fstream>
#include <sstream>
#include <unistd.h>

namespace tsdb::internal {
namespace {
std::uint64_t Hash(std::string_view text){std::uint64_t h=UINT64_C(14695981039346656037);
  for(unsigned char c:text){h^=c;h*=UINT64_C(1099511628211);}return h;}
bool SyncDir(const std::filesystem::path& path){int fd=::open(path.c_str(),O_RDONLY|O_DIRECTORY|O_CLOEXEC);
  if(fd<0)return false;bool okay=::fsync(fd)==0;if(::close(fd)!=0)okay=false;return okay;}
bool WriteAtomic(const std::filesystem::path& path,const std::string& content){auto temp=path;temp+=".tmp";
  int fd=::open(temp.c_str(),O_WRONLY|O_CREAT|O_TRUNC|O_CLOEXEC,0644);if(fd<0)return false;
  std::size_t pos=0;while(pos<content.size()){auto n=::write(fd,content.data()+pos,content.size()-pos);
    if(n<0&&errno==EINTR)continue;if(n<=0)break;pos+=static_cast<std::size_t>(n);}
  bool okay=pos==content.size()&&::fsync(fd)==0;if(::close(fd)!=0)okay=false;
  if(!okay||::rename(temp.c_str(),path.c_str())!=0||!SyncDir(path.parent_path())){::unlink(temp.c_str());return false;}
  return true;}
std::string Seal(std::string body){return body+std::to_string(Hash(body))+"\n";}
constexpr std::uintmax_t kMaxMetadataBytes=16*1024*1024;
constexpr std::size_t kMaxHighwater=1000000;
Result<std::string> ReadSealed(const std::filesystem::path& path){std::ifstream in(path,std::ios::binary);
  if(!in)return Result<std::string>::Failure(ErrorCode::PersistenceError,"metadata file missing");
  std::error_code ec;auto length=std::filesystem::file_size(path,ec);
  if(ec)return Result<std::string>::Failure(ErrorCode::PersistenceError,ec.message());
  if(length>kMaxMetadataBytes)return Result<std::string>::Failure(ErrorCode::CorruptMetadata,"metadata file too large");
  std::string s((std::istreambuf_iterator<char>(in)),{});if(in.bad()||s.size()>kMaxMetadataBytes||s.empty()||s.back()!='\n')
    return Result<std::string>::Failure(ErrorCode::CorruptMetadata,"invalid metadata length");
  auto last=s.rfind('\n',s.size()-2);if(last==std::string::npos)
    return Result<std::string>::Failure(ErrorCode::CorruptMetadata,"metadata checksum absent");
  auto body=s.substr(0,last+1);auto expected=std::to_string(Hash(body))+"\n";
  if(s.substr(last+1)!=expected)return Result<std::string>::Failure(ErrorCode::CorruptMetadata,"metadata checksum mismatch");
  return Result<std::string>::Success(std::move(body));}
} // namespace
Result<Checkpoint> ReadCheckpoint(const std::filesystem::path& root,std::uint32_t shard_count){
  std::error_code ec;if(!std::filesystem::exists(root/"CHECKPOINT",ec)){
    if(ec)return Result<Checkpoint>::Failure(ErrorCode::PersistenceError,ec.message());
    Checkpoint initial;initial.shard_offsets.resize(shard_count);return Result<Checkpoint>::Success(initial);}
  auto content=ReadSealed(root/"CHECKPOINT");if(!content)return Result<Checkpoint>::Failure(content.error().code,content.error().message);
  std::istringstream in(content.value());std::string magic;Checkpoint cp;std::uint32_t count=0;
  if(!(in>>magic>>cp.generation>>cp.version)||
      (magic!="TSDBCP1"&&magic!="TSDBCP2"&&magic!="TSDBCP3"&&magic!="TSDBCP4"))
    return Result<Checkpoint>::Failure(ErrorCode::CorruptMetadata,"invalid checkpoint header");
  if(magic=="TSDBCP4"){
    if(!(in>>cp.log_generation>>cp.commit_offset>>count))
      return Result<Checkpoint>::Failure(ErrorCode::CorruptMetadata,"invalid checkpoint log generation");
  } else if(!(in>>cp.commit_offset>>count))
    return Result<Checkpoint>::Failure(ErrorCode::CorruptMetadata,"invalid checkpoint offsets");
  if(count!=shard_count)
    return Result<Checkpoint>::Failure(ErrorCode::CorruptMetadata,"invalid checkpoint shard count");
  if((magic=="TSDBCP2"||magic=="TSDBCP3"||magic=="TSDBCP4")&&!(in>>cp.cutoff>>cp.cutoff_version))
    return Result<Checkpoint>::Failure(ErrorCode::CorruptMetadata,"invalid checkpoint cutoff");
  std::size_t highwater_count=0;
  if((magic=="TSDBCP3"||magic=="TSDBCP4")&&(!(in>>highwater_count)||highwater_count>kMaxHighwater))
    return Result<Checkpoint>::Failure(ErrorCode::CorruptMetadata,"invalid highwater count");
  cp.shard_offsets.resize(count);for(auto& offset:cp.shard_offsets)if(!(in>>offset))
    return Result<Checkpoint>::Failure(ErrorCode::CorruptMetadata,"invalid checkpoint offset");
  for(std::size_t i=0;i<highwater_count;++i){SeriesId id=0;std::int64_t timestamp=0;
    if(!(in>>id>>timestamp))return Result<Checkpoint>::Failure(ErrorCode::CorruptMetadata,"invalid highwater entry");
    cp.highwater.emplace_back(id,timestamp);}
  std::sort(cp.highwater.begin(),cp.highwater.end());
  for(std::size_t i=1;i<cp.highwater.size();++i)if(cp.highwater[i].first==cp.highwater[i-1].first)
    return Result<Checkpoint>::Failure(ErrorCode::CorruptMetadata,"duplicate highwater series");
  std::string extra;if(in>>extra)return Result<Checkpoint>::Failure(ErrorCode::CorruptMetadata,"checkpoint extra fields");
  return Result<Checkpoint>::Success(std::move(cp));
}
Result<CommitVersion> PublishManifest(const std::filesystem::path& root,CommitVersion generation,
    const std::vector<SegmentInfo>& segments){
  std::ostringstream body;body<<"TSDBMAN2 "<<generation<<' '<<segments.size()<<'\n';
  for(const auto& x:segments)body<<x.relative_path.generic_string()<<' '<<x.shard<<' '<<x.window<<' '<<x.generation<<' '<<x.min_timestamp<<'\n';
  auto sealed=Seal(body.str());
  if(segments.size()>100000||sealed.size()>kMaxMetadataBytes)
    return Result<CommitVersion>::Failure(ErrorCode::ResourceExhausted,"Manifest capacity exceeded");
  auto path=root/("MANIFEST."+std::to_string(generation));
  if(!WriteAtomic(path,sealed))return Result<CommitVersion>::Failure(ErrorCode::PersistenceError,"manifest publish failed");
  if(!WriteAtomic(root/"MANIFEST",Seal(std::string("TSDBHEAD1 ")+std::to_string(generation)+"\n")))
    return Result<CommitVersion>::Failure(ErrorCode::PersistenceError,"manifest head publish failed");
  return Result<CommitVersion>::Success(generation);
}
Result<std::vector<SegmentInfo>> ReadManifest(const std::filesystem::path& root,CommitVersion generation){
  if(generation==0)return Result<std::vector<SegmentInfo>>::Success({});
  auto content=ReadSealed(root/("MANIFEST."+std::to_string(generation)));
  if(!content)return Result<std::vector<SegmentInfo>>::Failure(content.error().code,content.error().message);
  std::istringstream in(content.value());std::string magic;CommitVersion stored=0;std::size_t count=0;
  if(!(in>>magic>>stored>>count)||(magic!="TSDBMAN1"&&magic!="TSDBMAN2")||stored!=generation||count>100000)
    return Result<std::vector<SegmentInfo>>::Failure(ErrorCode::CorruptMetadata,"invalid manifest header");
  const bool has_min_timestamp=(magic=="TSDBMAN2");
  std::vector<SegmentInfo> segments;for(std::size_t i=0;i<count;++i){SegmentInfo x;
    if(!(in>>x.relative_path>>x.shard>>x.window>>x.generation)||x.generation>generation||
       x.relative_path.is_absolute()||x.relative_path.string().find("..")!=std::string::npos)
      return Result<std::vector<SegmentInfo>>::Failure(ErrorCode::CorruptMetadata,"invalid manifest entry");
    if(has_min_timestamp&&!(in>>x.min_timestamp))
      return Result<std::vector<SegmentInfo>>::Failure(ErrorCode::CorruptMetadata,"invalid manifest min_timestamp");
    segments.push_back(std::move(x));}
  std::string extra;if(in>>extra)return Result<std::vector<SegmentInfo>>::Failure(ErrorCode::CorruptMetadata,"manifest extra entries");
  return Result<std::vector<SegmentInfo>>::Success(std::move(segments));
}
Result<CommitVersion> PublishCheckpoint(const std::filesystem::path& root,const Checkpoint& cp){
  // Never atomically replace the last recoverable checkpoint with an
  // image that ReadCheckpoint or ReadSealed would reject.
  if(cp.highwater.size()>kMaxHighwater)
    return Result<CommitVersion>::Failure(ErrorCode::ResourceExhausted,"checkpoint series limit exceeded");
  std::ostringstream body;body<<"TSDBCP4 "<<cp.generation<<' '<<cp.version<<' '<<cp.log_generation<<' '
    <<cp.commit_offset<<' '
    <<cp.shard_offsets.size()<<' '<<cp.cutoff<<' '<<cp.cutoff_version<<' '<<cp.highwater.size()<<'\n';
  for(auto offset:cp.shard_offsets)body<<offset<<'\n';
  for(const auto& [id,timestamp]:cp.highwater)body<<id<<' '<<timestamp<<'\n';
  auto sealed=Seal(body.str());
  if(sealed.size()>kMaxMetadataBytes)
    return Result<CommitVersion>::Failure(ErrorCode::ResourceExhausted,"checkpoint metadata limit exceeded");
  if(!WriteAtomic(root/"CHECKPOINT",sealed))
    return Result<CommitVersion>::Failure(ErrorCode::PersistenceError,"checkpoint publish failed");
  return Result<CommitVersion>::Success(cp.version);
}
} // namespace tsdb::internal
