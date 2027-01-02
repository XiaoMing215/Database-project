#include "durable.h"
#include <algorithm>
#include <array>
#include <bit>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <cstdlib>
#include <fcntl.h>
#include <fstream>
#include <map>
#include <new>
#include <optional>
#include <set>
#include <string>
#include <sys/stat.h>
#include <unistd.h>

namespace tsdb {
namespace {
using Bytes = std::vector<std::uint8_t>;
constexpr std::uint32_t kMagic = 0x31575354; // TSW1, little endian
constexpr std::size_t kMaxRecord = 64 * 1024 * 1024;
// The point budget excludes the PREPARE's batch, version, shard and count.
constexpr std::size_t kPrepareHeader = 8+8+4+4;
constexpr std::size_t PayloadLimit(std::uint64_t type){
  return kMaxRecord+(type==1?kPrepareHeader:0);
}
void Add(Bytes& out, std::uint64_t value, unsigned width) {
  for (unsigned i=0;i<width;++i) out.push_back(static_cast<std::uint8_t>(value >> (i*8)));
}
bool Take(const Bytes& bytes, std::size_t& pos, std::uint64_t& value, unsigned width) {
  if (width > bytes.size() - std::min(pos, bytes.size())) return false;
  value = 0;
  for (unsigned i=0;i<width;++i) value |= std::uint64_t(bytes[pos++]) << (i*8);
  return true;
}
std::uint64_t Hash(const Bytes& bytes) {
  std::uint64_t h = UINT64_C(14695981039346656037);
  for (auto byte:bytes) { h ^= byte; h *= UINT64_C(1099511628211); }
  return h;
}
Result<CommitVersion> IoError(std::string message) {
  return Result<CommitVersion>::Failure(ErrorCode::PersistenceError, std::move(message));
}
bool SyncDir(const std::filesystem::path& path) {
  int fd=::open(path.c_str(),O_RDONLY|O_DIRECTORY|O_CLOEXEC);
  if(fd<0) return false;
  bool okay=::fsync(fd)==0;
  if(::close(fd)!=0) okay=false;
  return okay;
}
bool WriteAll(int fd, const std::uint8_t* data, std::size_t size) {
  while(size) {
    auto written=::write(fd,data,size);
    if(written<0 && errno==EINTR) continue;
    if(written<=0) return false;
    data+=written; size-=static_cast<std::size_t>(written);
  }
  return true;
}
bool CreateDurableEmptyFile(const std::filesystem::path& path) {
  int fd=::open(path.c_str(),O_WRONLY|O_CREAT|O_EXCL|O_CLOEXEC,0644);
  if(fd<0)return false;
  bool okay=::fsync(fd)==0;
  if(::close(fd)!=0)okay=false;
  return okay&&SyncDir(path.parent_path());
}
struct AppendStats {std::uint64_t bytes=0,fsync_count=0,fsync_ns=0;};
struct EncodedRecord {std::uint8_t type;Bytes payload;};
bool AppendRecords(const std::filesystem::path& path,std::span<const EncodedRecord> records,
                   AppendStats* stats=nullptr) {
  if(records.empty())return true;
  int fd=::open(path.c_str(),O_WRONLY|O_CREAT|O_APPEND|O_CLOEXEC,0644);
  if(fd<0) return false;
  bool okay=true;std::uint64_t total=0;
  for(const auto& record:records){
    if(record.payload.size()>PayloadLimit(record.type)){okay=false;break;}
    // Each log has one appender. Stream large payloads without building
    // a second payload-sized frame. Incomplete tails follow normal recovery.
    const auto size=record.payload.size();
    const bool large=size>=64*1024;
    Bytes frame;frame.reserve(17+(large?0:size));
    Add(frame,kMagic,4);Add(frame,record.type,1);Add(frame,size,4);
    Add(frame,Hash(record.payload),8);
    if(!large)frame.insert(frame.end(),record.payload.begin(),record.payload.end());
    if(!WriteAll(fd,frame.data(),frame.size())){okay=false;break;}
    if(large&&!WriteAll(fd,record.payload.data(),size)){okay=false;break;}
    total+=17+size;
  }
  const char* fail_sync=std::getenv("TSDB_FAIL_SYNC_AT");
  bool inject=false;
  if(okay&&fail_sync)for(const auto& record:records)
    if((record.type==1&&std::string_view(fail_sync)=="prepare")||
       (record.type==2&&std::string_view(fail_sync)=="commit")||
       (record.type==3&&std::string_view(fail_sync)=="expire")){inject=true;break;}
  if(inject){
    if(stats)stats->bytes=total;
    ::close(fd);
    return false;
  }
  if(okay){
    auto start=std::chrono::steady_clock::now();
    auto synced=::fdatasync(fd)==0;
    if(stats){stats->fsync_count=1;stats->fsync_ns=std::chrono::duration_cast<std::chrono::nanoseconds>(
        std::chrono::steady_clock::now()-start).count();}
    okay=synced;
  }
  if(stats&&okay)stats->bytes=total;
  if(::close(fd)!=0) okay=false;
  // Append-only WAL/CommitLog: fdatasync persists data + size; the directory
  // entry is synced once at file creation (rotation / init), not per append.
  return okay;
}
bool AppendRecord(const std::filesystem::path& path,std::uint8_t type,const Bytes& payload,
                  AppendStats* stats=nullptr){
  std::array<EncodedRecord,1> records{{EncodedRecord{type,payload}}};
  return AppendRecords(path,records,stats);
}
struct Record { std::uint8_t type; Bytes payload; };
class RecordReader {
 public:
  static Result<RecordReader> Open(const std::filesystem::path& path,bool prepare_log,
                                   std::uint64_t start_offset) {
    RecordReader reader(path,prepare_log);
    std::error_code error;
    if(!std::filesystem::exists(path,error)) {
      if(error)return Result<RecordReader>::Failure(ErrorCode::PersistenceError,error.message());
      return Result<RecordReader>::Success(std::move(reader));
    }
    reader.size_=std::filesystem::file_size(path,error);
    if(error)return Result<RecordReader>::Failure(ErrorCode::PersistenceError,error.message());
    if(start_offset>reader.size_)
      return Result<RecordReader>::Failure(ErrorCode::CorruptMetadata,"checkpoint offset exceeds log size");
    reader.input_.open(path,std::ios::binary);
    if(!reader.input_)return Result<RecordReader>::Failure(ErrorCode::PersistenceError,"cannot open log");
    reader.offset_=start_offset;
    reader.input_.seekg(static_cast<std::streamoff>(start_offset));
    if(!reader.input_)return Result<RecordReader>::Failure(ErrorCode::PersistenceError,"cannot seek log checkpoint");
    return Result<RecordReader>::Success(std::move(reader));
  }

  Result<std::optional<Record>> Next() {
    if(offset_==size_)return Result<std::optional<Record>>::Success(std::nullopt);
    if(size_-offset_<17)return TruncateTail();
    std::array<std::uint8_t,17> header{};
    input_.read(reinterpret_cast<char*>(header.data()),header.size());
    if(!input_)return Result<std::optional<Record>>::Failure(ErrorCode::PersistenceError,"log header read failed");
    Bytes frame(header.begin(),header.end());
    std::size_t pos=0;std::uint64_t magic=0,type=0,length=0,hash=0;
    if(!Take(frame,pos,magic,4)||!Take(frame,pos,type,1)||!Take(frame,pos,length,4)||
       !Take(frame,pos,hash,8)||magic!=kMagic||length>PayloadLimit(type))
      return Result<std::optional<Record>>::Failure(ErrorCode::CorruptLog,"invalid log frame");
    if(size_-offset_-17<length)return TruncateTail();
    Bytes payload(static_cast<std::size_t>(length));
    input_.read(reinterpret_cast<char*>(payload.data()),static_cast<std::streamsize>(length));
    if(!input_)return Result<std::optional<Record>>::Failure(ErrorCode::PersistenceError,"log payload read failed");
    if(Hash(payload)!=hash){
      if(prepare_log_&&offset_+17+length==size_)return TruncateTail();
      return Result<std::optional<Record>>::Failure(ErrorCode::CorruptLog,"log checksum mismatch");
    }
    offset_+=17+length;
    return Result<std::optional<Record>>::Success(Record{static_cast<std::uint8_t>(type),std::move(payload)});
  }

 private:
  RecordReader(std::filesystem::path path,bool prepare_log)
      : path_(std::move(path)),prepare_log_(prepare_log) {}
  Result<std::optional<Record>> TruncateTail() {
    if(::truncate(path_.c_str(),static_cast<off_t>(offset_))!=0)
      return Result<std::optional<Record>>::Failure(ErrorCode::PersistenceError,"cannot truncate torn log tail");
    size_=offset_;
    return Result<std::optional<Record>>::Success(std::nullopt);
  }
  std::filesystem::path path_;
  bool prepare_log_;
  std::ifstream input_;
  std::uint64_t size_=0,offset_=0;
};
std::filesystem::path WalPath(const std::filesystem::path& root, std::uint32_t shard,
                              std::uint64_t generation=0) {
  return root/("shard-"+std::to_string(shard))/"WAL"/("wal-"+std::to_string(generation)+".log");
}
std::filesystem::path CommitLogPath(const std::filesystem::path& root,std::uint64_t generation) {
  return root/"COMMITLOG"/("commit-"+std::to_string(generation)+".log");
}
bool NeedsAutoCompaction(const std::filesystem::path& root,
                         const std::vector<internal::SegmentInfo>& segments,
                         std::int64_t cutoff,Config config) {
  for(const auto& task:internal::PlanCompactions(root,segments,cutoff,config)){
    if(task.full_expire||task.inputs.size()>=config.compaction_trigger_segments)return true;
    if(task.window==internal::WindowId(cutoff,config.window_ms)&&cutoff%config.window_ms!=0)
      for(const auto& input:task.inputs)if(input.min_timestamp<cutoff)return true;
  }
  return false;
}
void CrashAt(const char* event) {
  const char* request=std::getenv("TSDB_CRASH_AT");
  if(request && std::string_view(request)==event) ::_exit(77);
}
bool CopySuffixDurably(const std::filesystem::path& source,std::uint64_t offset,
                       const std::filesystem::path& destination) {
  int input=::open(source.c_str(),O_RDONLY|O_CLOEXEC);
  if(input<0&&errno!=ENOENT)return false;
  struct stat status{};
  if(input>=0&&(::fstat(input,&status)!=0||offset>static_cast<std::uint64_t>(status.st_size))){
    ::close(input);return false;
  }
  if(input<0&&offset!=0)return false;
  int output=::open(destination.c_str(),O_WRONLY|O_CREAT|O_EXCL|O_CLOEXEC,0644);
  if(output<0){if(input>=0)::close(input);return false;}
  bool okay=true;std::array<std::uint8_t,64*1024> buffer{};
  if(input>=0&&::lseek(input,static_cast<off_t>(offset),SEEK_SET)<0)okay=false;
  while(okay&&input>=0){auto count=::read(input,buffer.data(),buffer.size());
    if(count<0&&errno==EINTR)continue;
    if(count<0){okay=false;break;}
    if(count==0)break;
    okay=WriteAll(output,buffer.data(),static_cast<std::size_t>(count));
  }
  if(okay)okay=::fsync(output)==0;
  if(input>=0&&::close(input)!=0)okay=false;
  if(::close(output)!=0)okay=false;
  if(okay)okay=SyncDir(destination.parent_path());
  if(!okay)::unlink(destination.c_str());
  return okay;
}
std::optional<std::uint64_t> LogGeneration(std::string_view name,std::string_view prefix) {
  if(!name.starts_with(prefix)||!name.ends_with(".log"))return std::nullopt;
  name.remove_prefix(prefix.size());name.remove_suffix(4);
  std::uint64_t generation=0;auto parsed=std::from_chars(name.data(),name.data()+name.size(),generation);
  if(parsed.ec!=std::errc{}||parsed.ptr!=name.data()+name.size())return std::nullopt;
  return generation;
}
struct Prepare { CommitVersion id,version; std::uint32_t shard; std::vector<DataPoint> points; };
bool ParsePrepare(const Bytes& data,Prepare& out) {
  std::size_t pos=0; std::uint64_t shard=0,count=0,value=0;
  if(!Take(data,pos,out.id,8)||!Take(data,pos,out.version,8)||!Take(data,pos,shard,4)||!Take(data,pos,count,4)) return false;
  if(shard>UINT32_MAX || count>(data.size()-pos)/24) return false;
  out.shard=static_cast<std::uint32_t>(shard);
  out.points.reserve(count);
  for(std::uint64_t i=0;i<count;++i) {
    DataPoint point{};
    if(!Take(data,pos,point.series_id,8)||!Take(data,pos,value,8)) return false;
    point.timestamp=std::bit_cast<std::int64_t>(value);
    if(!Take(data,pos,value,8)) return false;
    point.value=std::bit_cast<double>(value);
    out.points.push_back(point);
  }
  return pos==data.size();
}
Result<std::optional<Prepare>> NextPrepare(RecordReader& reader,std::uint32_t shard,
                                           CommitVersion& previous_id) {
  auto record=reader.Next();
  if(!record)return Result<std::optional<Prepare>>::Failure(record.error().code,record.error().message);
  if(!record.value())return Result<std::optional<Prepare>>::Success(std::nullopt);
  Prepare prepare{};
  if(record.value()->type!=1||!ParsePrepare(record.value()->payload,prepare)||
     prepare.shard!=shard||prepare.id!=prepare.version||prepare.id<=previous_id)
    return Result<std::optional<Prepare>>::Failure(ErrorCode::CorruptLog,"invalid or out-of-order PREPARE");
  previous_id=prepare.id;
  return Result<std::optional<Prepare>>::Success(std::optional<Prepare>(std::move(prepare)));
}
Bytes EncodePrepare(CommitVersion id, std::uint32_t shard, const std::vector<DataPoint>& points) {
  Bytes data;data.reserve(24+24*points.size());
  Add(data,id,8); Add(data,id,8); Add(data,shard,4); Add(data,points.size(),4);
  for(const auto& point:points) {
    Add(data,point.series_id,8); Add(data,std::bit_cast<std::uint64_t>(point.timestamp),8);
    Add(data,std::bit_cast<std::uint64_t>(point.value),8);
  }
  return data;
}
struct Commit { CommitVersion id,version; std::vector<std::uint32_t> shards; };
bool ParseCommit(const Bytes& data,Commit& out) {
  std::size_t pos=0; std::uint64_t count=0,value=0;
  if(!Take(data,pos,out.id,8)||!Take(data,pos,out.version,8)||!Take(data,pos,count,4)) return false;
  if(count>(data.size()-pos)/4) return false;
  for(std::uint64_t i=0;i<count;++i) {
    if(!Take(data,pos,value,4)) return false;
    out.shards.push_back(static_cast<std::uint32_t>(value));
  }
  return pos==data.size();
}
Bytes EncodeCommit(CommitVersion id,const std::map<std::uint32_t,std::vector<DataPoint>>& shards) {
  Bytes data; Add(data,id,8); Add(data,id,8); Add(data,shards.size(),4);
  for(const auto& [shard,points]:shards) { (void)points; Add(data,shard,4); }
  return data;
}
Bytes EncodeExpire(CommitVersion version,std::int64_t cutoff){Bytes data;
  Add(data,version,8);Add(data,std::bit_cast<std::uint64_t>(cutoff),8);return data;}
bool ParseExpire(const Bytes& data,CommitVersion& version,std::int64_t& cutoff){
  std::size_t pos=0;std::uint64_t bits=0;
  if(!Take(data,pos,version,8)||!Take(data,pos,bits,8)||pos!=data.size())return false;
  cutoff=std::bit_cast<std::int64_t>(bits);return true;}
} // namespace

Result<std::unique_ptr<Engine::DurableState>> Engine::DurableState::Open(
    const std::filesystem::path& path,Config config) {
  auto state=std::unique_ptr<DurableState>(new DurableState(path,config));
  std::error_code error;
  std::filesystem::create_directories(path/"COMMITLOG",error);
  if(error) return Result<std::unique_ptr<DurableState>>::Failure(ErrorCode::PersistenceError,error.message());
  if(!SyncDir(path)) return Result<std::unique_ptr<DurableState>>::Failure(ErrorCode::PersistenceError,"cannot sync database directory");
  for(std::uint32_t shard=0;shard<config.shard_count;++shard) {
    std::filesystem::create_directories(WalPath(path,shard).parent_path(),error);
    if(error) return Result<std::unique_ptr<DurableState>>::Failure(ErrorCode::PersistenceError,error.message());
    if(!SyncDir(path) || !SyncDir((path/("shard-"+std::to_string(shard)))))
      return Result<std::unique_ptr<DurableState>>::Failure(ErrorCode::PersistenceError,"cannot sync shard directory");
  }
  auto opening_checkpoint=internal::ReadCheckpoint(path,config.shard_count);
  if(!opening_checkpoint)return Result<std::unique_ptr<DurableState>>::Failure(
      opening_checkpoint.error().code,opening_checkpoint.error().message);
  const auto log_generation=opening_checkpoint.value().log_generation;
  const auto commit_log=CommitLogPath(path,log_generation);
  const auto marker=path/"COMMITLOG"/"INITIALIZED";
  const bool has_log=std::filesystem::exists(commit_log,error);
  if(error)return Result<std::unique_ptr<DurableState>>::Failure(ErrorCode::PersistenceError,error.message());
  const bool has_marker=std::filesystem::exists(marker,error);
  if(error)return Result<std::unique_ptr<DurableState>>::Failure(ErrorCode::PersistenceError,error.message());
  const bool has_counter=std::filesystem::exists(path/"NEXTID",error);
  if(error)return Result<std::unique_ptr<DurableState>>::Failure(ErrorCode::PersistenceError,error.message());
  const bool has_checkpoint=std::filesystem::exists(path/"CHECKPOINT",error);
  if(error)return Result<std::unique_ptr<DurableState>>::Failure(ErrorCode::PersistenceError,error.message());
  if(!has_log&&(has_marker||has_counter||has_checkpoint)){
    auto checkpoint=opening_checkpoint;
    CommitVersion next_id=1;
    std::ifstream counter(path/"NEXTID");
    if(counter){std::string value;std::getline(counter,value);
      auto parsed=std::from_chars(value.data(),value.data()+value.size(),next_id);
      if(parsed.ec!=std::errc{}||parsed.ptr!=value.data()+value.size())
        return Result<std::unique_ptr<DurableState>>::Failure(ErrorCode::CorruptLog,"invalid NEXTID");}
    if(next_id!=checkpoint.value().version+1)
      return Result<std::unique_ptr<DurableState>>::Failure(ErrorCode::CorruptLog,"Commit Log missing with uncheckpointed operations");
    if(!CreateDurableEmptyFile(commit_log))
      return Result<std::unique_ptr<DurableState>>::Failure(ErrorCode::PersistenceError,"cannot restore empty Commit Log");
    if(checkpoint.value().commit_offset!=0){
      checkpoint.value().commit_offset=0;
      auto published=internal::PublishCheckpoint(path,checkpoint.value());
      if(!published)return Result<std::unique_ptr<DurableState>>::Failure(published.error().code,published.error().message);
    }
  }
  if(has_marker&&has_log){
    auto checkpoint=opening_checkpoint;
    auto log_size=std::filesystem::file_size(commit_log,error);
    if(error)return Result<std::unique_ptr<DurableState>>::Failure(ErrorCode::PersistenceError,error.message());
    if(log_size<checkpoint.value().commit_offset){
      if(log_size!=0)return Result<std::unique_ptr<DurableState>>::Failure(
          ErrorCode::CorruptMetadata,"checkpoint offset exceeds Commit Log size");
      CommitVersion next_id=1;
      std::ifstream counter(path/"NEXTID");
      if(counter){std::string value;std::getline(counter,value);
        auto parsed=std::from_chars(value.data(),value.data()+value.size(),next_id);
        if(parsed.ec!=std::errc{}||parsed.ptr!=value.data()+value.size())
          return Result<std::unique_ptr<DurableState>>::Failure(ErrorCode::CorruptLog,"invalid NEXTID");}
      if(next_id!=checkpoint.value().version+1)
        return Result<std::unique_ptr<DurableState>>::Failure(ErrorCode::CorruptLog,"Commit Log shorter than checkpoint");
      checkpoint.value().commit_offset=0;
      auto published=internal::PublishCheckpoint(path,checkpoint.value());
      if(!published)return Result<std::unique_ptr<DurableState>>::Failure(published.error().code,published.error().message);
    }
  }
  if(!has_log&&!has_counter&&!has_checkpoint&&!CreateDurableEmptyFile(commit_log))
    return Result<std::unique_ptr<DurableState>>::Failure(ErrorCode::PersistenceError,"cannot initialize Commit Log");
  auto recovered=state->Recover();
  if(!recovered) return Result<std::unique_ptr<DurableState>>::Failure(recovered.error().code,recovered.error().message);
  if(std::filesystem::exists(commit_log,error)&&!has_marker&&!CreateDurableEmptyFile(marker))
    return Result<std::unique_ptr<DurableState>>::Failure(ErrorCode::PersistenceError,"cannot mark Commit Log initialized");
  if(error)return Result<std::unique_ptr<DurableState>>::Failure(ErrorCode::PersistenceError,error.message());
  auto cleaned=state->CleanupOrphans();
  if(!cleaned) return Result<std::unique_ptr<DurableState>>::Failure(cleaned.error().code,cleaned.error().message);
  auto logs_cleaned=state->CleanupObsoleteLogs(false);
  if(!logs_cleaned)return Result<std::unique_ptr<DurableState>>::Failure(
      logs_cleaned.error().code,logs_cleaned.error().message);
  state->worker_=std::thread([raw=state.get()]{raw->WorkerLoop();});
  auto shard_threads=std::min(config.shard_worker_threads,config.shard_count);
  for(std::uint32_t i=0;i<shard_threads;++i)
    state->shard_workers_.emplace_back([raw=state.get()]{raw->ShardWorkerLoop();});
  state->mutation_worker_=std::thread([raw=state.get()]{raw->MutationLoop();});
  if(state->memory_.ActiveBlockBytes()>=config.memtable_soft_bytes)
    state->ScheduleAutoFlush();
  if(NeedsAutoCompaction(state->path_,state->segments_,state->memory_.cutoff(),config))
    state->ScheduleAutoCompaction();
  return Result<std::unique_ptr<DurableState>>::Success(std::move(state));
}
Engine::DurableState::~DurableState() {
  write_budget_.Close();
  {std::lock_guard lock(mutation_mutex_);stop_mutation_=true;}
  mutation_cv_.notify_all();mutation_space_cv_.notify_all();
  if(mutation_worker_.joinable())mutation_worker_.join();
  {std::lock_guard lock(shard_worker_mutex_);stop_shard_workers_=true;}
  shard_worker_cv_.notify_all();
  for(auto& worker:shard_workers_)if(worker.joinable())worker.join();
  {std::lock_guard lock(worker_mutex_);stop_worker_=true;}
  worker_cv_.notify_all();
  if(worker_.joinable())worker_.join();
}
void Engine::DurableState::WorkerLoop() {
  for(;;){
    MaintenanceRequest request;
    std::chrono::steady_clock::time_point dequeued_at;
    bool automatic=false;
    {
      std::unique_lock lock(worker_mutex_);
      worker_cv_.wait_for(lock,std::chrono::milliseconds(100),[&]{return stop_worker_||
          auto_flush_requested_||auto_compact_requested_||!maintenance_requests_.empty();});
      if(maintenance_requests_.empty()&&!auto_flush_requested_&&stop_worker_)return;
      if(maintenance_requests_.empty()&&!auto_flush_requested_&&!auto_compact_requested_){lock.unlock();CollectRetired();continue;}
      if(auto_compact_requested_&&!auto_flush_requested_&&maintenance_requests_.empty()){
        auto ready=auto_compact_enqueued_at_+std::chrono::seconds(1);
        if(std::chrono::steady_clock::now()<ready){
          worker_cv_.wait_until(lock,ready,[&]{return stop_worker_||auto_flush_requested_||
              !maintenance_requests_.empty();});
          continue;
        }
      }
      if(auto_flush_requested_){
        automatic=true;auto_flush_requested_=false;auto_flush_running_=true;
        request.compact=false;request.enqueued_at=auto_flush_enqueued_at_;
      } else if(!maintenance_requests_.empty()){
        request=std::move(maintenance_requests_.front());maintenance_requests_.pop_front();
      } else if(auto_compact_requested_){
        automatic=true;auto_compact_requested_=false;auto_compact_running_=true;
        request.compact=true;request.enqueued_at=auto_compact_enqueued_at_;
      } else {
        continue;
      }
      dequeued_at=std::chrono::steady_clock::now();
    }
    worker_cv_.notify_all();
    if(std::getenv("TSDB_TEST_PAUSE_MAINTENANCE"))
      std::this_thread::sleep_for(std::chrono::milliseconds(500));
    auto maintenance_start=std::chrono::steady_clock::now();
    Result<CommitVersion> result=Result<CommitVersion>::Failure(ErrorCode::Fatal,"maintenance did not run");
    try{result=request.compact?CompactImpl():FlushImpl();}
    catch(const std::exception& e){result=Result<CommitVersion>::Failure(ErrorCode::Fatal,e.what());}
    {
      std::lock_guard lock(mutex_);
      metrics_.maintenance_queue_wait_ns+=std::chrono::duration_cast<std::chrono::nanoseconds>(
          dequeued_at-request.enqueued_at).count();
      auto maintenance_ns=std::chrono::duration_cast<std::chrono::nanoseconds>(
          std::chrono::steady_clock::now()-maintenance_start).count();
      if(request.compact){metrics_.compaction_wall_ns+=maintenance_ns;++metrics_.compaction_operations;}
      else {metrics_.flush_wall_ns+=maintenance_ns;++metrics_.flush_operations;}
      if(!automatic)++metrics_.maintenance_requests_completed;
      if(automatic){
        if(request.compact){++metrics_.automatic_compactions;
          if(!result){++metrics_.automatic_compaction_failures;fatal_=true;}}
        else {++metrics_.automatic_flushes;
          if(!result){++metrics_.automatic_flush_failures;fatal_=true;}}
      }
    }
    if(automatic){std::lock_guard lock(worker_mutex_);
      if(request.compact)auto_compact_running_=false;else auto_flush_running_=false;}
    if(automatic&&result&&!request.compact&&
       memory_.ActiveBlockBytes()>=config_.memtable_soft_bytes)ScheduleAutoFlush();
    memory_cv_.notify_all();
    if(!automatic)request.promise.set_value(std::move(result));
  }
}
void Engine::DurableState::ScheduleAutoFlush() {
  {
    std::lock_guard lock(worker_mutex_);
    if(auto_flush_requested_||auto_flush_running_||stop_worker_)return;
    auto_flush_requested_=true;
    auto_flush_enqueued_at_=std::chrono::steady_clock::now();
  }
  worker_cv_.notify_one();
}
void Engine::DurableState::ScheduleAutoCompaction() {
  {
    std::lock_guard lock(worker_mutex_);
    if(auto_compact_requested_||auto_compact_running_||stop_worker_)return;
    auto_compact_requested_=true;
    auto_compact_enqueued_at_=std::chrono::steady_clock::now();
  }
  worker_cv_.notify_one();
}

Result<CommitVersion> Engine::DurableState::Recover() {
  auto checkpoint=internal::ReadCheckpoint(path_,config_.shard_count);
  if(!checkpoint) return Result<CommitVersion>::Failure(checkpoint.error().code,checkpoint.error().message);
  checkpoint_=checkpoint.value();
  active_log_generation_=checkpoint_.log_generation;
  if(checkpoint_.cutoff_version>checkpoint_.version)
    return Result<CommitVersion>::Failure(ErrorCode::CorruptMetadata,"checkpoint cutoff version exceeds checkpoint");
  if(checkpoint_.cutoff_version>0)memory_.ApplyExpire(checkpoint_.cutoff,checkpoint_.cutoff_version);
  auto manifest=internal::ReadManifest(path_,checkpoint_.generation);
  if(!manifest) return Result<CommitVersion>::Failure(manifest.error().code,manifest.error().message);
  segments_=manifest.value();
  for(auto& info:segments_) {
    if(info.shard>=config_.shard_count)
      return Result<CommitVersion>::Failure(ErrorCode::CorruptMetadata,"manifest shard outside configuration");
    auto validated=internal::ValidateSegment(path_,info);
    if(!validated)return Result<CommitVersion>::Failure(validated.error().code,validated.error().message);
    info.min_timestamp=validated.value().min_timestamp;
    info.max_timestamp=validated.value().max_timestamp;
  }
  if(checkpoint_.version>0) {
    if(segments_.empty()&&checkpoint_.cutoff_version!=checkpoint_.version&&checkpoint_.highwater.empty())
      return Result<CommitVersion>::Failure(ErrorCode::CorruptMetadata,"checkpoint has no Segment data");
    memory_.RestoreVersion(checkpoint_.version);
  } else if(!segments_.empty()) return Result<CommitVersion>::Failure(ErrorCode::CorruptMetadata,"Segment without checkpoint");
  for(const auto& [id,timestamp]:checkpoint_.highwater)memory_.RestoreLast(id,timestamp);
  std::vector<RecordReader> wal_readers;
  wal_readers.reserve(config_.shard_count);
  for(std::uint32_t shard=0;shard<config_.shard_count;++shard) {
    auto opened=RecordReader::Open(WalPath(path_,shard,active_log_generation_),true,
                                   checkpoint_.shard_offsets[shard]);
    if(!opened)return Result<CommitVersion>::Failure(opened.error().code,opened.error().message);
    wal_readers.push_back(std::move(opened.value()));
  }
  auto commits=RecordReader::Open(CommitLogPath(path_,active_log_generation_),false,
                                  checkpoint_.commit_offset);
  if(!commits)return Result<CommitVersion>::Failure(commits.error().code,commits.error().message);
  std::vector<CommitVersion> last_prepared(config_.shard_count,0);
  CommitVersion last_version=checkpoint_.version;
  for(;;) {
    auto read=commits.value().Next();
    if(!read)return Result<CommitVersion>::Failure(read.error().code,read.error().message);
    if(!read.value())break;
    const auto& record=*read.value();
    if(record.type==3){CommitVersion version=0;std::int64_t cutoff=0;
      if(!ParseExpire(record.payload,version,cutoff))
        return Result<CommitVersion>::Failure(ErrorCode::CorruptLog,"invalid EXPIRE");
      if(version<=checkpoint_.version)continue;
      if(version<=last_version||cutoff<=memory_.cutoff())
        return Result<CommitVersion>::Failure(ErrorCode::CorruptLog,"out of order EXPIRE");
      last_version=version;memory_.ApplyExpire(cutoff,version);continue;
    }
    Commit commit{};
    if(record.type!=2 || !ParseCommit(record.payload,commit) || commit.id!=commit.version)
      return Result<CommitVersion>::Failure(ErrorCode::CorruptLog,"invalid COMMIT");
    if(commit.version<=checkpoint_.version)continue;
    if(commit.version<=last_version)
      return Result<CommitVersion>::Failure(ErrorCode::CorruptLog,"out of order COMMIT");
    last_version=commit.version;
    std::vector<DataPoint> all;
    std::set<std::uint32_t> unique;
    for(auto shard:commit.shards) {
      if(shard>=config_.shard_count || !unique.insert(shard).second)
        return Result<CommitVersion>::Failure(ErrorCode::CorruptLog,"invalid COMMIT shard");
      for(;;){
        auto prepared=NextPrepare(wal_readers[shard],shard,last_prepared[shard]);
        if(!prepared)return Result<CommitVersion>::Failure(prepared.error().code,prepared.error().message);
        if(!prepared.value()||prepared.value()->id>commit.id)
          return Result<CommitVersion>::Failure(ErrorCode::CorruptLog,"COMMIT missing PREPARE");
        if(prepared.value()->id<commit.id)continue; // Orphan PREPARE without a COMMIT.
        auto& points=prepared.value()->points;
        if(all.empty())all=std::move(points);
        else all.insert(all.end(),points.begin(),points.end());
        break;
      }
    }
    if(all.empty()) return Result<CommitVersion>::Failure(ErrorCode::CorruptLog,"empty COMMIT");
    auto valid=memory_.Validate(all);
    if(!valid) return Result<CommitVersion>::Failure(ErrorCode::CorruptLog,"invalid committed point order");
    if(memory_.ProjectedBlockBytes(all)>config_.memtable_hard_bytes)
      return Result<CommitVersion>::Failure(ErrorCode::ResourceExhausted,
          "recovery WAL exceeds MemTable block limit");
    auto reserved=memory_.ReserveCapacity(all);
    if(!reserved) return Result<CommitVersion>::Failure(reserved.error().code,reserved.error().message);
    memory_.ApplyPrepared(all,commit.version);
  }
  // Validate orphan PREPARE records too, without retaining their payloads.
  for(std::uint32_t shard=0;shard<config_.shard_count;++shard){
    for(;;){
      auto prepared=NextPrepare(wal_readers[shard],shard,last_prepared[shard]);
      if(!prepared)return Result<CommitVersion>::Failure(prepared.error().code,prepared.error().message);
      if(!prepared.value())break;
    }
  }
  std::ifstream counter(path_/"NEXTID");
  if(counter) {
    std::string value; std::getline(counter,value);
    auto parsed=std::from_chars(value.data(),value.data()+value.size(),next_id_);
    if(parsed.ec!=std::errc{} || parsed.ptr!=value.data()+value.size() || next_id_<=last_version)
      return Result<CommitVersion>::Failure(ErrorCode::CorruptLog,"invalid NEXTID");
  } else if(last_version!=0) {
    return Result<CommitVersion>::Failure(ErrorCode::CorruptLog,"NEXTID missing");
  }
  return Result<CommitVersion>::Success(last_version);
}

Result<CommitVersion> Engine::DurableState::AllocateId() {
  auto ids=AllocateIds(1);if(!ids)return Result<CommitVersion>::Failure(ids.error().code,ids.error().message);
  return Result<CommitVersion>::Success(ids.value().front());
}
Result<std::vector<CommitVersion>> Engine::DurableState::AllocateIds(std::size_t count) {
  if(count==0)return Result<std::vector<CommitVersion>>::Success({});
  if(count>UINT64_MAX-next_id_)return Result<std::vector<CommitVersion>>::Failure(
      ErrorCode::PersistenceError,"commit ID exhausted");
  auto tmp=path_/"NEXTID.tmp";
  auto content=std::to_string(next_id_+count)+"\n";
  int fd=::open(tmp.c_str(),O_WRONLY|O_CREAT|O_TRUNC|O_CLOEXEC,0644);
  if(fd<0)return Result<std::vector<CommitVersion>>::Failure(ErrorCode::PersistenceError,"cannot write NEXTID");
  bool okay=WriteAll(fd,reinterpret_cast<const std::uint8_t*>(content.data()),content.size()) && ::fsync(fd)==0;
  if(::close(fd)!=0) okay=false;
  if(!okay || ::rename(tmp.c_str(),(path_/"NEXTID").c_str())!=0 || !SyncDir(path_))
    return Result<std::vector<CommitVersion>>::Failure(ErrorCode::PersistenceError,"cannot persist NEXTID");
  std::vector<CommitVersion> ids;ids.reserve(count);
  for(std::size_t i=0;i<count;++i)ids.push_back(next_id_++);
  return Result<std::vector<CommitVersion>>::Success(std::move(ids));
}

Result<CommitVersion> Engine::DurableState::Write(std::span<const DataPoint> points,std::vector<DataPoint> owned) {
  if(points.size()>std::min<std::uint64_t>(kMaxRecord,write_budget_.limit_bytes())/sizeof(DataPoint))
    return Result<CommitVersion>::Failure(
        ErrorCode::ResourceExhausted,"write batch exceeds in-flight byte budget");
  try {
    auto request=std::make_shared<MutationRequest>(); request->kind=MutationKind::Write;
    auto lease=write_budget_.Acquire(points.size(),sizeof(DataPoint));
    if(!lease)return Result<CommitVersion>::Failure(ErrorCode::Fatal,"engine is closing");
    request->payload_lease=std::move(*lease);
    if(owned.empty())request->points.assign(points.begin(),points.end());
    else request->points=std::move(owned);
    request->enqueued_at=std::chrono::steady_clock::now(); auto response=request->promise.get_future();
    { std::unique_lock lock(mutation_mutex_);
      mutation_space_cv_.wait(lock,[&]{return stop_mutation_||mutation_requests_.size()<config_.write_queue_limit;});
      if(stop_mutation_)return Result<CommitVersion>::Failure(ErrorCode::Fatal,"engine is closing");
      mutation_requests_.push_back(request); }
    mutation_cv_.notify_one(); return response.get();
  } catch(const std::bad_alloc&) {
    return Result<CommitVersion>::Failure(ErrorCode::ResourceExhausted,"cannot queue write batch");
  }
}
Result<CommitVersion> Engine::DurableState::Expire(std::int64_t cutoff) {
  auto request=std::make_shared<MutationRequest>();request->kind=MutationKind::Expire;
  request->cutoff=cutoff;request->enqueued_at=std::chrono::steady_clock::now();
  auto response=request->promise.get_future();
  {
    std::unique_lock lock(mutation_mutex_);
    mutation_space_cv_.wait(lock,[&]{return stop_mutation_||mutation_requests_.size()<config_.write_queue_limit;});
    if(stop_mutation_)return Result<CommitVersion>::Failure(ErrorCode::Fatal,"engine is closing");
    mutation_requests_.push_back(request);
  }
  mutation_cv_.notify_one();return response.get();
}
void Engine::DurableState::MutationLoop() {
  for(;;){
    std::vector<std::shared_ptr<MutationRequest>> group;
    {
      std::unique_lock lock(mutation_mutex_);
      mutation_cv_.wait(lock,[&]{return stop_mutation_||!mutation_requests_.empty();});
      if(mutation_requests_.empty()&&stop_mutation_)return;
      if(mutation_requests_.front()->kind==MutationKind::Expire){
        group.push_back(mutation_requests_.front());mutation_requests_.pop_front();
      }else{
        auto deadline=std::chrono::steady_clock::now()+
            std::chrono::microseconds(config_.write_group_wait_us);
        while(group.size()<config_.write_group_max){
          while(mutation_requests_.empty()&&!stop_mutation_&&
                std::chrono::steady_clock::now()<deadline)
            mutation_cv_.wait_until(lock,deadline);
          if(mutation_requests_.empty()||mutation_requests_.front()->kind==MutationKind::Expire)break;
          group.push_back(mutation_requests_.front());mutation_requests_.pop_front();
          if(std::chrono::steady_clock::now()>=deadline)break;
        }
      }
    }
    mutation_space_cv_.notify_all();
    try{
      if(group.front()->kind==MutationKind::Expire)ProcessExpire(group.front());
      else ProcessWriteGroup(group);
    }catch(const std::exception& error){
      {std::lock_guard lock(mutex_);fatal_=true;}
      for(auto& request:group)request->Complete(Result<CommitVersion>::Failure(
          ErrorCode::Fatal,error.what()));
      memory_cv_.notify_all();
    }
  }
}
void Engine::DurableState::ShardWorkerLoop() {
  for(;;){
    std::shared_ptr<ShardPrepareTask> task;
    {
      std::unique_lock lock(shard_worker_mutex_);
      shard_worker_cv_.wait(lock,[&]{return stop_shard_workers_||!shard_tasks_.empty();});
      if(shard_tasks_.empty()&&stop_shard_workers_)return;
      task=shard_tasks_.front();shard_tasks_.pop_front();
    }
    auto active=active_shard_prepares_.fetch_add(1)+1;
    auto peak=peak_shard_prepares_.load();
    while(active>peak&&!peak_shard_prepares_.compare_exchange_weak(peak,active)){}
    if(const char* delay=std::getenv("TSDB_TEST_PREPARE_DELAY_MS")){
      char* end=nullptr;auto milliseconds=std::strtol(delay,&end,10);
      if(end!=delay&&*end=='\0'&&milliseconds>0&&milliseconds<=1000)
        std::this_thread::sleep_for(std::chrono::milliseconds(milliseconds));
    }
    CrashAt(("before_prepare_"+std::to_string(task->shard)).c_str());
    std::vector<EncodedRecord> records;AppendStats stats;bool okay=false;
    try{records.reserve(task->batches.size());
      for(const auto& [id,points]:task->batches)
        records.push_back({1,EncodePrepare(id,task->shard,points)});
      CrashAt("after_prepare_encode");
      okay=AppendRecords(WalPath(path_,task->shard,task->generation),records,&stats);
    }catch(const std::bad_alloc&){okay=false;}
    if(okay){CrashAt("after_prepare");CrashAt(("after_prepare_"+std::to_string(task->shard)).c_str());}
    active_shard_prepares_.fetch_sub(1);
    task->promise.set_value({okay,stats.bytes,stats.fsync_count,stats.fsync_ns});
  }
}
void Engine::DurableState::ProcessWriteGroup(
    std::vector<std::shared_ptr<MutationRequest>> requests) {
  std::vector<std::shared_ptr<MutationRequest>> accepted;
  std::size_t index=0;
  while(index<requests.size()){
    {
      std::lock_guard lock(mutex_);
      if(fatal_){
        for(;index<requests.size();++index)requests[index]->Complete(
            Result<CommitVersion>::Failure(ErrorCode::Fatal,"engine requires recovery"));
        for(auto& request:accepted)request->Complete(
            Result<CommitVersion>::Failure(ErrorCode::Fatal,"engine requires recovery"));
        return;
      }
      metrics_.coordinator_wait_ns+=std::chrono::duration_cast<std::chrono::nanoseconds>(
          std::chrono::steady_clock::now()-requests[index]->enqueued_at).count();
    }
    auto validation_start=std::chrono::steady_clock::now();
    auto reserved=memory_.ValidateAndReserve(requests[index]->points,config_.memtable_hard_bytes);
    {std::lock_guard lock(mutex_);metrics_.write_validation_reserve_ns+=
        std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now()-validation_start).count();}
    if(reserved){accepted.push_back(requests[index]);++index;continue;}
    if(reserved.error().code==ErrorCode::TimestampNotIncreasing||
       reserved.error().code==ErrorCode::BelowExpireCutoff||
       reserved.error().code==ErrorCode::InvalidArgument){
      {std::lock_guard lock(mutex_);++metrics_.validation_rejections;}
      requests[index]->Complete(Result<CommitVersion>::Failure(
          reserved.error().code,reserved.error().message));++index;continue;
    }
    if(reserved.error().code==ErrorCode::ResourceExhausted){
      if(!accepted.empty()){
        std::lock_guard lock(mutation_mutex_);
        for(std::size_t i=requests.size();i>index;--i)mutation_requests_.push_front(requests[i-1]);
        mutation_cv_.notify_one();break;
      }
      if(memory_.ActiveBlockBytes()==0){
        requests[index]->Complete(Result<CommitVersion>::Failure(
            ErrorCode::ResourceExhausted,"batch exceeds MemTable block limit"));++index;continue;
      }
      auto blocked_at=std::chrono::steady_clock::now();auto flushed=EnqueueMaintenance(false);
      {std::lock_guard lock(mutex_);metrics_.write_backpressure_ns+=
          std::chrono::duration_cast<std::chrono::nanoseconds>(
              std::chrono::steady_clock::now()-blocked_at).count();}
      if(flushed)continue;
      {std::lock_guard lock(mutex_);fatal_=true;}
      for(;index<requests.size();++index)requests[index]->Complete(
          Result<CommitVersion>::Failure(ErrorCode::Fatal,
              "MemTable flush failed; engine requires recovery"));
      memory_cv_.notify_all();return;
    }
    {std::lock_guard lock(mutex_);fatal_=true;}
    for(auto& request:accepted)request->Complete(Result<CommitVersion>::Failure(
        reserved.error().code,reserved.error().message));
    for(;index<requests.size();++index)requests[index]->Complete(
        Result<CommitVersion>::Failure(reserved.error().code,reserved.error().message));
    memory_cv_.notify_all();return;
  }
  if(accepted.empty())return;
  auto allocation_start=std::chrono::steady_clock::now();
  auto allocated=AllocateIds(accepted.size());
  {std::lock_guard lock(mutex_);metrics_.write_id_allocation_ns+=
      std::chrono::duration_cast<std::chrono::nanoseconds>(
          std::chrono::steady_clock::now()-allocation_start).count();}
  if(!allocated){
    {std::lock_guard lock(mutex_);fatal_=true;}
    for(auto& request:accepted)request->Complete(Result<CommitVersion>::Failure(
        allocated.error().code,allocated.error().message));memory_cv_.notify_all();return;
  }
  std::vector<std::map<std::uint32_t,std::vector<DataPoint>>> routes(accepted.size());
  for(std::size_t i=0;i<accepted.size();++i){
    const auto& batch=accepted[i]->points;
    if(batch.size()>=65536){
      std::vector<std::size_t> counts(config_.shard_count);
      for(const auto& point:batch)++counts[ShardForSeries(point.series_id,config_)];
      for(std::uint32_t shard=0;shard<counts.size();++shard)
        if(counts[shard])routes[i][shard].reserve(counts[shard]);
    }
    for(const auto& point:batch)routes[i][ShardForSeries(point.series_id,config_)].push_back(point);
  }
  CrashAt("after_prepare_route");
  std::shared_lock epoch_lock(log_epoch_mutex_);auto generation=active_log_generation_;
  std::map<std::uint32_t,std::shared_ptr<ShardPrepareTask>> tasks;
  for(std::size_t i=0;i<accepted.size();++i)for(auto& [shard,points]:routes[i]){
    auto& task=tasks[shard];if(!task){task=std::make_shared<ShardPrepareTask>();
      task->shard=shard;task->generation=generation;}
    task->batches.emplace_back(allocated.value()[i],std::move(points));
  }
  std::vector<std::pair<std::uint32_t,std::future<ShardPrepareResult>>> futures;
  auto prepare_start=std::chrono::steady_clock::now();
  {
    std::lock_guard lock(shard_worker_mutex_);
    for(auto& [shard,task]:tasks){futures.emplace_back(shard,task->promise.get_future());
      shard_tasks_.push_back(task);}
  }
  shard_worker_cv_.notify_all();bool prepared=true;
  for(auto& [shard,future]:futures){auto result=future.get();prepared=prepared&&result.okay;
    std::lock_guard lock(mutex_);metrics_.shard_wal_bytes[shard]+=result.bytes;
    metrics_.shard_fsync_count[shard]+=result.fsync_count;
    metrics_.shard_fsync_ns[shard]+=result.fsync_ns;
    metrics_.shard_requests[shard]+=tasks[shard]->batches.size();}
  {std::lock_guard lock(mutex_);metrics_.write_prepare_wall_ns+=
      std::chrono::duration_cast<std::chrono::nanoseconds>(
          std::chrono::steady_clock::now()-prepare_start).count();}
  {std::lock_guard lock(mutex_);metrics_.max_parallel_shard_prepares=std::max(
      metrics_.max_parallel_shard_prepares,peak_shard_prepares_.load());}
  if(!prepared){
    {std::lock_guard lock(mutex_);fatal_=true;}
    for(auto& request:accepted)request->Complete(Result<CommitVersion>::Failure(
        ErrorCode::PersistenceError,"PREPARE sync failed; reopen required"));
    memory_cv_.notify_all();return;
  }
  CrashAt("before_commit");std::vector<EncodedRecord> commits;commits.reserve(accepted.size());
  for(std::size_t i=0;i<accepted.size();++i)
    commits.push_back({2,EncodeCommit(allocated.value()[i],routes[i])});
  AppendStats stats;auto commit_start=std::chrono::steady_clock::now();
  auto committed=AppendRecords(CommitLogPath(path_,generation),commits,&stats);
  {
    std::lock_guard lock(mutex_);metrics_.commit_log_bytes+=stats.bytes;
    metrics_.commit_fsync_count+=stats.fsync_count;metrics_.commit_fsync_ns+=stats.fsync_ns;
    metrics_.write_commit_wall_ns+=std::chrono::duration_cast<std::chrono::nanoseconds>(
        std::chrono::steady_clock::now()-commit_start).count();
  }
  if(!committed){
    {std::lock_guard lock(mutex_);fatal_=true;}
    for(auto& request:accepted)request->Complete(Result<CommitVersion>::Failure(
        ErrorCode::OutcomeUnknown,"COMMIT sync outcome unknown"));
    memory_cv_.notify_all();return;
  }
  CrashAt("after_commit");bool should_flush=false;
  auto apply_start=std::chrono::steady_clock::now();
  {
    std::lock_guard lock(mutex_);
    for(std::size_t i=0;i<accepted.size();++i){
      memory_.ApplyPrepared(accepted[i]->points,allocated.value()[i]);CrashAt("after_apply");}
    CrashAt("after_publish");++metrics_.group_commits;
    metrics_.grouped_write_requests+=accepted.size();metrics_.max_write_group_size=std::max<std::uint64_t>(
        metrics_.max_write_group_size,accepted.size());
    metrics_.write_apply_publish_ns+=std::chrono::duration_cast<std::chrono::nanoseconds>(
        std::chrono::steady_clock::now()-apply_start).count();
    should_flush=memory_.ActiveBlockBytes()>=config_.memtable_soft_bytes;
  }
  epoch_lock.unlock();
  for(std::size_t i=0;i<accepted.size();++i)
    accepted[i]->Complete(Result<CommitVersion>::Success(allocated.value()[i]));
  if(should_flush)ScheduleAutoFlush();
}
void Engine::DurableState::ProcessExpire(const std::shared_ptr<MutationRequest>& request) {
  {std::lock_guard lock(mutex_);metrics_.coordinator_wait_ns+=
      std::chrono::duration_cast<std::chrono::nanoseconds>(
          std::chrono::steady_clock::now()-request->enqueued_at).count();
    if(fatal_){request->Complete(Result<CommitVersion>::Failure(
        ErrorCode::Fatal,"engine requires recovery"));return;}}
  auto validation_start=std::chrono::steady_clock::now();auto current=memory_.cutoff();
  {std::lock_guard lock(mutex_);metrics_.write_validation_reserve_ns+=
      std::chrono::duration_cast<std::chrono::nanoseconds>(
          std::chrono::steady_clock::now()-validation_start).count();}
  if(request->cutoff<current){request->Complete(Result<CommitVersion>::Failure(
      ErrorCode::CutoffRegression,"cutoff regression"));return;}
  if(request->cutoff==current){request->Complete(
      Result<CommitVersion>::Success(memory_.cutoff_version()));return;}
  auto allocation_start=std::chrono::steady_clock::now();auto allocated=AllocateId();
  {std::lock_guard lock(mutex_);metrics_.write_id_allocation_ns+=
      std::chrono::duration_cast<std::chrono::nanoseconds>(
          std::chrono::steady_clock::now()-allocation_start).count();}
  if(!allocated){
    {std::lock_guard lock(mutex_);fatal_=true;}request->Complete(allocated);return;}
  std::shared_lock epoch_lock(log_epoch_mutex_);auto generation=active_log_generation_;
  CrashAt("before_expire");AppendStats stats;
  auto commit_start=std::chrono::steady_clock::now();
  auto expired=AppendRecord(CommitLogPath(path_,generation),3,
                            EncodeExpire(allocated.value(),request->cutoff),&stats);
  bool compact=false;
  {
    std::lock_guard lock(mutex_);metrics_.commit_log_bytes+=stats.bytes;
    metrics_.commit_fsync_count+=stats.fsync_count;metrics_.commit_fsync_ns+=stats.fsync_ns;
    metrics_.write_commit_wall_ns+=std::chrono::duration_cast<std::chrono::nanoseconds>(
        std::chrono::steady_clock::now()-commit_start).count();
    if(!expired)fatal_=true;
    else{CrashAt("after_expire");auto apply_start=std::chrono::steady_clock::now();
      memory_.ApplyExpire(request->cutoff,allocated.value());
      metrics_.write_apply_publish_ns+=std::chrono::duration_cast<std::chrono::nanoseconds>(
          std::chrono::steady_clock::now()-apply_start).count();
      CrashAt("after_expire_publish");compact=NeedsAutoCompaction(path_,segments_,request->cutoff,config_);}
  }
  epoch_lock.unlock();
  if(!expired){request->Complete(Result<CommitVersion>::Failure(
      ErrorCode::OutcomeUnknown,"EXPIRE sync outcome unknown"));memory_cv_.notify_all();return;}
  request->Complete(Result<CommitVersion>::Success(allocated.value()));
  if(compact)ScheduleAutoCompaction();
}
Result<internal::QuerySources> Engine::DurableState::Capture(const std::set<SeriesId>& ids,
    std::int64_t start,std::int64_t end) {
  auto permit_wait_start=std::chrono::steady_clock::now();
  auto permit=query_permit_pool_->Acquire();
  query_permit_wait_ns_.fetch_add(std::chrono::duration_cast<std::chrono::nanoseconds>(
      std::chrono::steady_clock::now()-permit_wait_start).count(),std::memory_order_relaxed);
  if(!permit)return Result<internal::QuerySources>::Failure(permit.error().code,permit.error().message);
  struct CaptureTimer {std::atomic<std::uint64_t>& total;std::chrono::steady_clock::time_point start;
    ~CaptureTimer(){total.fetch_add(std::chrono::duration_cast<std::chrono::nanoseconds>(
        std::chrono::steady_clock::now()-start).count(),std::memory_order_relaxed);}};
  CaptureTimer capture_timer{query_capture_ns_,std::chrono::steady_clock::now()};
  struct CaptureGuard {std::atomic<std::size_t>& count;bool active=false;
    ~CaptureGuard(){if(active)count.fetch_sub(1);}};
  CaptureGuard guard{active_captures_};
  std::vector<internal::SegmentInfo> segments;
  internal::QuerySources sources;
  sources.permit=std::move(permit.value());
  std::uint64_t source_bytes=0;
  using Output=Result<internal::QuerySources>;
  auto make_lease=[&]{
    auto l=std::make_shared<internal::QueryLease>();
    l->used=query_source_bytes_active_;
    l->spill=query_spill_;
    l->total_limit=config_.query_total_source_bytes;
    return l;
  };
  auto matches=[&](const auto& s){
    return s&&s->version==sources.version&&s->generation==sources.manifest_generation&&
           s->cutoff==sources.cutoff&&s->start==start&&s->end==end&&s->ids==ids;
  };
  auto finish=[&]() -> Output {
    auto lease=make_lease();
    lease->permit=std::move(sources.permit);
    if(sources.snapshot){
      const auto& snapshot=*sources.snapshot;
      sources.root=path_;
      sources.decode_limit=config_.query_decode_bytes;
      // Keep the immutable inputs charged once until the last reader leaves.
      // Each reader still pays for its heap, offsets, pages and run workspace.
      source_bytes=internal::kIndexScratchBytes+internal::kRunWorkspaceBytes+
          snapshot.files.size()*(sizeof(std::size_t)+sizeof(internal::BlockKeyOrder))+
          snapshot.memory.size()*(sizeof(std::size_t)+2*3*sizeof(std::uint64_t));
      const auto fair=config_.query_total_source_bytes/config_.query_concurrency_limit;
      sources.decode_reserved=std::min<std::uint64_t>(sources.decode_limit,
          std::max<std::uint64_t>(internal::kMinimumDecodeBytes,fair/8));
      lease->elastic=query_elastic_;
      lease->elastic_limit=config_.query_total_source_bytes/3;
      // The base decode allocation is reducible only during admission.
      while(!lease->Reserve(source_bytes+sources.decode_reserved)){
        if(sources.decode_reserved==internal::kMinimumDecodeBytes)
          return Output::Failure(ErrorCode::ResourceExhausted,"concurrent query source budget exceeded");
        sources.decode_reserved=std::max(internal::kMinimumDecodeBytes,sources.decode_reserved/2);
      }
      const auto base_page=std::max<std::uint64_t>(1,fair/16/sizeof(internal::PendingBlock));
      auto page=snapshot.page_capacity;
      while(!lease->Reserve(page*sizeof(internal::PendingBlock),page>base_page)){
        if(page==1)return Output::Failure(ErrorCode::ResourceExhausted,"cannot reserve query index page");
        page=(page+1)/2;
      }
      sources.page_capacity=page;
    }else if(!lease->Reserve(source_bytes)){
      return Output::Failure(ErrorCode::ResourceExhausted,"concurrent query source budget exceeded");
    }
    sources.lease=std::move(lease);
    return Output::Success(std::move(sources));
  };
  {
    std::lock_guard lock(mutex_);
    active_captures_.fetch_add(1);
    guard.active=true;
    sources.version=memory_.version();
    sources.cutoff=memory_.cutoff();
    sources.manifest_generation=checkpoint_.generation;
    if(start>=end||end<=sources.cutoff||ids.empty())return finish();
    if(auto existing=last_snapshot_.lock();matches(existing)){
      sources.snapshot=std::move(existing);
      return finish();
    }
    sources.memory=memory_.Capture(ids,start,end);
    for(const auto& view:sources.memory){
      auto bytes=sizeof(internal::SeriesView)+view.blocks.size()*sizeof(view.blocks[0]);
      if(bytes>config_.query_source_bytes-source_bytes)
        return Result<internal::QuerySources>::Failure(ErrorCode::ResourceExhausted,"query source memory limit exceeded");
      source_bytes+=bytes;
    }
    if(start<end){
      auto effective_start=std::max(start,sources.cutoff);
      if(effective_start<end){
        auto first=internal::WindowId(effective_start,config_.window_ms);
        auto last=internal::WindowId(end-1,config_.window_ms);
        std::set<std::uint32_t> shards;
        for(auto id:ids)shards.insert(ShardForSeries(id,config_));
        for(const auto& info:segments_){
          if(info.window<first||info.window>last||info.min_timestamp>=end||info.max_timestamp<effective_start||
             !shards.contains(info.shard))continue;
          if(segments.size()>=config_.query_file_limit)
            return Result<internal::QuerySources>::Failure(ErrorCode::ResourceExhausted,"query candidate Segment limit exceeded");
          auto bytes=sizeof(internal::SegmentInfo)+info.relative_path.native().size();
          if(bytes>config_.query_source_bytes-source_bytes)
            return Result<internal::QuerySources>::Failure(ErrorCode::ResourceExhausted,
                "query candidate metadata limit exceeded");
          source_bytes+=bytes;
          segments.push_back(info);
        }
      }
    }
  }
  std::shared_ptr<internal::QuerySnapshot> snapshot;
  auto effective_start=std::max(start,sources.cutoff);
  if(segments.empty())return finish();

  // Preserve the single-series block-statistics fast path. Wide scans pin
  // files once and defer index traversal until the merge needs another page.
  if(segments.size()==1&&ids.size()==1){
    auto located=internal::LocateSegmentSeries(path_,segments.front(),ids,effective_start,end,
                                               config_.query_source_bytes-source_bytes);
    if(!located)return Result<internal::QuerySources>::Failure(located.error().code,located.error().message);
    sources.segments=std::move(located.value());
    for(const auto& series:sources.segments)
      source_bytes+=sizeof(internal::SegmentSeries)+series.blocks.size()*sizeof(internal::BlockRef);
  }else{
    // Candidate paths have already been charged. Include separate pin
    // handles, the file ordering vector, requested IDs and fixed scratch.
    auto overhead=ids.size()*64;
    for(const auto& info:segments)
      overhead+=sizeof(internal::QueryFile)-sizeof(info)+sizeof(internal::SegmentFile)+
          path_.native().size()+info.relative_path.native().size()+64;
    if(overhead>config_.query_source_bytes-source_bytes)
      return Result<internal::QuerySources>::Failure(ErrorCode::ResourceExhausted,"query snapshot limit exceeded");
    source_bytes+=overhead;
    const auto capacity=config_.query_source_bytes-source_bytes;
    const auto available=capacity>internal::kIndexScratchBytes?capacity-internal::kIndexScratchBytes:0;
    const auto target=std::max<std::size_t>(128,segments.size()*ids.size()*2);
    sources.page_capacity=std::min<std::uint64_t>(target,
        std::min<std::uint64_t>(4*1024*1024,available)/sizeof(internal::PendingBlock));
    if(!sources.page_capacity)return Result<internal::QuerySources>::Failure(
        ErrorCode::ResourceExhausted,"no space for query index page");
    snapshot=std::make_shared<internal::QuerySnapshot>();
    snapshot->ids=ids;
    snapshot->version=sources.version;
    snapshot->cutoff=sources.cutoff;
    snapshot->generation=sources.manifest_generation;
    snapshot->start=start;
    snapshot->end=end;
    snapshot->page_capacity=sources.page_capacity;
    snapshot->memory=std::move(sources.memory);
    snapshot->files.reserve(segments.size());
    for(auto& info:segments){
      auto file=std::make_shared<internal::SegmentFile>(path_/info.relative_path);
      if(!file->valid())return Result<internal::QuerySources>::Failure(
          ErrorCode::PersistenceError,"cannot pin Segment");
      auto first=info.min_timestamp;
      snapshot->files.push_back({std::move(info),std::move(file),{first,0}});
    }
  }
  {
    std::lock_guard lock(mutex_);
    auto pin=[&](const auto& file){
      auto& handles=pins_[file->path()];
      std::erase_if(handles,[](const auto& weak){return weak.expired();});
      handles.push_back(file);
    };
    for(const auto& series:sources.segments)pin(series.file);
    if(snapshot){
      // A matching reader may have finished pinning while we did file I/O.
      if(auto existing=last_snapshot_.lock();matches(existing)){
        sources.snapshot=std::move(existing);
      }else{
        snapshot->charge=make_lease();
        if(!snapshot->charge->Reserve(source_bytes))
          return Output::Failure(ErrorCode::ResourceExhausted,"cannot reserve query snapshot");
        for(const auto& candidate:snapshot->files)pin(candidate.file);
        last_snapshot_=snapshot;
        sources.snapshot=std::move(snapshot);
      }
    }
  }
  return finish();
}
Result<CommitVersion> Engine::DurableState::EnqueueMaintenance(bool compact) {
  std::promise<Result<CommitVersion>> request;
  auto response=request.get_future();
  auto wait_start=std::chrono::steady_clock::now();
  std::size_t queued=0;
  {
    std::unique_lock lock(worker_mutex_);
    worker_cv_.wait(lock,[&]{return stop_worker_||
        maintenance_requests_.size()<config_.maintenance_queue_limit;});
    if(stop_worker_)
      return Result<CommitVersion>::Failure(ErrorCode::Fatal,"maintenance worker is stopping");
    maintenance_requests_.push_back({compact,std::move(request),std::chrono::steady_clock::now()});
    queued=maintenance_requests_.size();
  }
  {
    std::lock_guard lock(mutex_);
    metrics_.maintenance_enqueue_wait_ns+=std::chrono::duration_cast<std::chrono::nanoseconds>(
        std::chrono::steady_clock::now()-wait_start).count();
    metrics_.maintenance_queue_peak=std::max<std::uint64_t>(metrics_.maintenance_queue_peak,queued);
  }
  worker_cv_.notify_one();
  return response.get();
}
Result<CommitVersion> Engine::DurableState::Flush() {
  return EnqueueMaintenance(false);
}
Result<CommitVersion> Engine::DurableState::Compact() {
  return EnqueueMaintenance(true);
}
EngineMetrics Engine::DurableState::SnapshotMetrics() {
  std::lock_guard lock(mutex_);
  auto snapshot=metrics_;
  snapshot.active_memtable_block_bytes=memory_.ActiveBlockBytes();
  snapshot.query_spill_runs=query_spill_->runs.load(std::memory_order_relaxed);
  snapshot.query_spill_bytes=query_spill_->bytes.load(std::memory_order_relaxed);
  snapshot.query_source_bytes_active=query_source_bytes_active_->load(std::memory_order_relaxed);
  snapshot.query_permit_wait_ns=query_permit_wait_ns_.load(std::memory_order_relaxed);
  snapshot.query_capture_ns=query_capture_ns_.load(std::memory_order_relaxed);
  snapshot.active_queries=query_permit_pool_->Active();
  snapshot.peak_active_queries=query_permit_pool_->Peak();
  return snapshot;
}
Result<CommitVersion> Engine::DurableState::FlushImpl() {
  std::lock_guard flush_guard(flush_mutex_);
  std::vector<internal::SeriesView> snapshot;
  std::uint64_t segment_bytes=0;
  internal::Checkpoint next;
  CommitVersion generation=0;
  {
    std::unique_lock epoch_lock(log_epoch_mutex_);
    std::lock_guard lock(mutex_);
    if(fatal_) return Result<CommitVersion>::Failure(ErrorCode::Fatal,"engine requires recovery");
    snapshot=memory_.CaptureAll();
    if(snapshot.empty()&&checkpoint_.version==memory_.version())
      return Result<CommitVersion>::Success(memory_.version());
    generation=checkpoint_.generation+1;
    next.generation=generation;next.version=memory_.version();
    next.cutoff=memory_.cutoff();next.cutoff_version=memory_.cutoff_version();
    next.highwater=memory_.LastTimestamps();
    std::error_code error;
    next.log_generation=active_log_generation_;
    next.commit_offset=std::filesystem::file_size(CommitLogPath(path_,active_log_generation_),error);
    if(error) return IoError("cannot stat Commit Log for checkpoint");
    for(std::uint32_t shard=0;shard<config_.shard_count;++shard){
      auto wal=WalPath(path_,shard,active_log_generation_);auto size=std::filesystem::file_size(wal,error);
      if(error){error.clear();size=0;}next.shard_offsets.push_back(size);
    }
  }
  // CaptureAll pins the blocks and their valid prefix. Timestamps within a
  // series increase, so each window is a single contiguous range of indices.
  struct Slice { const internal::SeriesView* view; std::size_t first,last; };
  struct Group { std::vector<Slice> ranges; std::size_t count=0; };
  std::map<std::pair<std::uint32_t,std::int64_t>,Group> groups;
  auto at=[](const internal::SeriesView& view,std::size_t i)->const DataPoint& {
    return (*view.blocks[i/internal::kMemBlockPoints])[i%internal::kMemBlockPoints].point;
  };
  for(const auto& view:snapshot){
    const auto shard=ShardForSeries(view.id,config_);
    for(std::size_t i=0;i<view.size;){
      const auto first=i++;
      const auto window=internal::WindowId(at(view,first).timestamp,config_.window_ms);
      while(i<view.size&&internal::WindowId(at(view,i).timestamp,config_.window_ms)==window)++i;
      auto& group=groups[{shard,window}];
      group.ranges.push_back({&view,first,i});
      group.count+=i-first;
    }
  }
  std::vector<internal::SegmentInfo> files=segments_;
  for(const auto& [key,group]:groups) {
    internal::SegmentWriter writer(path_,config_,key.first,key.second,generation,group.count);
    for(const auto& range:group.ranges){
      for(auto i=range.first;i<range.last;++i){
        if(!writer.Append(at(*range.view,i)))
          return Result<CommitVersion>::Failure(writer.error()->code,writer.error()->message);
      }
    }
    auto written=writer.Finish();
    if(!written)return Result<CommitVersion>::Failure(written.error().code,written.error().message);
    for(auto& part:written.value()){
      std::error_code size_error;
      auto size=std::filesystem::file_size(path_/part.relative_path,size_error);
      if(size_error)return IoError("cannot stat flushed Segment");
      segment_bytes+=size;
      files.push_back(std::move(part));
      CrashAt("after_segment");
    }
  }
  groups.clear();
  snapshot.clear();
  CrashAt("before_manifest");
  auto published=internal::PublishManifest(path_,generation,files);
  if(!published) return published;
  CrashAt("after_manifest");
  CrashAt("before_checkpoint");
  if(std::getenv("TSDB_TEST_PAUSE_LOG_ROTATION"))
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
  std::unique_lock epoch_lock(log_epoch_mutex_);
  std::unique_lock lock(mutex_);
  if(std::getenv("TSDB_FAIL_CLEAR_PREPARE"))
    return Result<CommitVersion>::Failure(ErrorCode::PersistenceError,
        "injected MemTable handoff preparation failure");
  auto clear=memory_.PrepareClearThrough(next.version);
  if(!clear)return Result<CommitVersion>::Failure(clear.error().code,clear.error().message);
  auto advanced=RotateCheckpointLogs(next);
  if(!advanced)return advanced;
  checkpoint_=std::move(next);
  segments_=std::move(files);
  clear.value()();
  metrics_.flush_segment_bytes_written+=segment_bytes;
  CrashAt("after_checkpoint");
  auto published_checkpoint=checkpoint_;
  bool compact=NeedsAutoCompaction(path_,segments_,memory_.cutoff(),config_);
  lock.unlock();
  epoch_lock.unlock();
  auto reclaimed=CleanupObsoleteLogs(true);
  if(!reclaimed){
    std::lock_guard metrics_lock(mutex_);++metrics_.log_rotation_failures;
  }
  if(compact)ScheduleAutoCompaction();
  return Result<CommitVersion>::Success(published_checkpoint.version);
}
Result<CommitVersion> Engine::DurableState::RotateCheckpointLogs(internal::Checkpoint& checkpoint) {
  if(active_log_generation_==UINT64_MAX)return IoError("log generation exhausted");
  const auto next_generation=active_log_generation_+1;
  std::vector<std::filesystem::path> created;
  auto copy=[&](const auto& source,std::uint64_t offset,const auto& destination){
    if(!CopySuffixDurably(source,offset,destination))return false;
    created.push_back(destination);return true;
  };
  CrashAt("before_log_rotation");
  if(!copy(CommitLogPath(path_,active_log_generation_),checkpoint.commit_offset,
           CommitLogPath(path_,next_generation))){
    ++metrics_.log_rotation_failures;return IoError("cannot rotate Commit Log");
  }
  for(std::uint32_t shard=0;shard<config_.shard_count;++shard){
    if(!copy(WalPath(path_,shard,active_log_generation_),checkpoint.shard_offsets[shard],
             WalPath(path_,shard,next_generation))){
      for(const auto& path:created){std::error_code ignored;std::filesystem::remove(path,ignored);}
      ++metrics_.log_rotation_failures;return IoError("cannot rotate Shard WAL");
    }
  }
  CrashAt("after_log_rotation_copy");
  checkpoint.log_generation=next_generation;
  checkpoint.commit_offset=0;
  std::fill(checkpoint.shard_offsets.begin(),checkpoint.shard_offsets.end(),0);
  auto advanced=internal::PublishCheckpoint(path_,checkpoint);
  if(!advanced){
    fatal_=true;++metrics_.log_rotation_failures;
    return Result<CommitVersion>::Failure(ErrorCode::OutcomeUnknown,
        "checkpoint publish outcome unknown; reopen required");
  }
  CrashAt("after_log_checkpoint");
  active_log_generation_=next_generation;
  ++metrics_.log_rotations;
  return advanced;
}
Result<CommitVersion> Engine::DurableState::CleanupObsoleteLogs(bool count_metrics) {
  std::uint64_t removed_bytes=0;bool changed=false;
  auto clean=[&](const std::filesystem::path& directory,std::string_view prefix)->bool{
    std::error_code error;std::filesystem::directory_iterator it(directory,error),end;
    if(error)return false;
    for(;it!=end;it.increment(error)){
      if(error)return false;
      if(!it->is_regular_file(error)){if(error)return false;continue;}
      auto generation=LogGeneration(it->path().filename().string(),prefix);
      if(!generation||*generation==active_log_generation_)continue;
      auto size=it->file_size(error);if(error)return false;
      if(!std::filesystem::remove(it->path(),error)||error)return false;
      removed_bytes+=size;changed=true;
    }
    return !changed||SyncDir(directory);
  };
  if(!clean(path_/"COMMITLOG","commit-"))return IoError("cannot remove obsolete Commit Log");
  for(std::uint32_t shard=0;shard<config_.shard_count;++shard)
    if(!clean(WalPath(path_,shard).parent_path(),"wal-"))return IoError("cannot remove obsolete Shard WAL");
  if(count_metrics)metrics_.log_bytes_reclaimed+=removed_bytes;
  return Result<CommitVersion>::Success(checkpoint_.version);
}
void Engine::DurableState::CollectRetired() {
  std::lock_guard lock(mutex_);
  if(active_captures_.load()!=0)return;
  for(auto it=retired_.begin();it!=retired_.end();){
    auto path=path_/it->relative_path;
    auto found=pins_.find(path);
    bool referenced=false;
    if(found!=pins_.end()){
      auto& handles=found->second;
      handles.erase(std::remove_if(handles.begin(),handles.end(),
          [](const auto& weak){return weak.expired();}),handles.end());
      referenced=!handles.empty();
    }
    if(referenced){++it;continue;}
    CrashAt("before_reclaim_delete");
    std::error_code error;std::filesystem::remove(path,error);
    if(error){++it;continue;}
    CrashAt("after_reclaim_delete");
    if(found!=pins_.end())pins_.erase(found);
    it=retired_.erase(it);
  }
}
Result<CommitVersion> Engine::DurableState::CleanupOrphans() {
  std::set<std::filesystem::path> live;
  for(const auto& segment:segments_)live.insert(segment.relative_path.lexically_normal());
  for(std::uint32_t shard=0;shard<config_.shard_count;++shard){
    const auto shard_path=path_/("shard-"+std::to_string(shard));
    std::error_code error;
    std::filesystem::recursive_directory_iterator it(shard_path,error),end;
    if(error)return IoError("cannot inspect retired Segments: "+error.message());
    for(;it!=end;it.increment(error)){
      if(error)return IoError("cannot inspect retired Segments: "+error.message());
      if(!it->is_regular_file(error)){
        if(error)return IoError("cannot inspect retired Segments: "+error.message());
        continue;
      }
      auto filename=it->path().filename().string();
      if(filename.starts_with("segment-")&&filename.ends_with(".tsm.tmp")){
        std::filesystem::remove(it->path(),error);
        if(error)return IoError("cannot remove stale Segment temp: "+error.message());
        if(!SyncDir(it->path().parent_path()))
          return IoError("cannot sync stale Segment temp cleanup");
        continue;
      }
      if(it->path().extension()!=".tsm")continue;
      auto relative=it->path().lexically_relative(path_).lexically_normal();
      if(live.contains(relative))continue;
      std::filesystem::remove(it->path(),error);
      if(error)return IoError("cannot remove retired Segment: "+error.message());
    }
  }
  return Result<CommitVersion>::Success(checkpoint_.version);
}
Result<CommitVersion> Engine::DurableState::CompactImpl() {
  std::lock_guard flush_guard(flush_mutex_);
  std::vector<internal::SegmentInfo> current;
  internal::Checkpoint next;
  std::int64_t cutoff=0;
  {
    std::lock_guard lock(mutex_);
    if(fatal_)return Result<CommitVersion>::Failure(ErrorCode::Fatal,"engine requires recovery");
    current=segments_;next=checkpoint_;cutoff=memory_.cutoff();
  }
  auto tasks=internal::PlanCompactions(path_,current,cutoff,config_);
  if(!tasks.empty())CrashAt("after_compaction_plan");
  if(tasks.empty()){CollectRetired();return Result<CommitVersion>::Success(next.version);}
  auto generation=next.generation+1;
  std::uint64_t read_bytes=0,written_bytes=0;
  std::set<std::filesystem::path> replaced;
  std::vector<internal::SegmentInfo> outputs;
  for(const auto& task:tasks){
    const auto previous_bytes=read_bytes;
    for(const auto& input:task.inputs)replaced.insert(input.relative_path);
    if(!task.full_expire)for(const auto& input:task.inputs){
      std::error_code size_error;
      auto size=std::filesystem::file_size(path_/input.relative_path,size_error);
      if(size_error)return IoError("cannot stat compaction input");
      read_bytes+=size;
    }
    auto result=internal::RunCompaction(path_,config_,task,generation,read_bytes-previous_bytes);
    if(!result)return Result<CommitVersion>::Failure(result.error().code,result.error().message);
    for(auto& part:result.value()){
      std::error_code size_error;
      auto size=std::filesystem::file_size(path_/part.relative_path,size_error);
      if(size_error)return IoError("cannot stat compaction output");
      written_bytes+=size;
      outputs.push_back(std::move(part));
    }
  }
  std::vector<internal::SegmentInfo> files;
  for(const auto& info:current)if(!replaced.contains(info.relative_path))files.push_back(info);
  files.insert(files.end(),outputs.begin(),outputs.end());
  if(next.highwater.empty()){
    std::map<SeriesId,std::int64_t> highs;
    for(const auto& info:current){
      auto read=internal::ScanSegment(path_,info,[&](const DataPoint& point){
        auto found=highs.find(point.series_id);
        if(found==highs.end()||found->second<point.timestamp)highs[point.series_id]=point.timestamp;
        return true;
      });
      if(!read)return Result<CommitVersion>::Failure(read.error().code,read.error().message);
    }
    for(const auto& [id,time]:highs)next.highwater.emplace_back(id,time);
  }
  CrashAt("before_compaction_manifest");
  auto published=internal::PublishManifest(path_,generation,files);
  if(!published)return published;
  CrashAt("after_compaction_manifest");
  next.generation=generation;
  {
    std::lock_guard lock(mutex_);
    auto persisted=internal::PublishCheckpoint(path_,next);
    if(!persisted)return persisted;
    checkpoint_=std::move(next);
    segments_=std::move(files);
    metrics_.compaction_bytes_read+=read_bytes;
    metrics_.compaction_bytes_written+=written_bytes;
    for(const auto& info:current)if(replaced.contains(info.relative_path))retired_.push_back(info);
  }
  CrashAt("after_compaction_checkpoint");
  CollectRetired();
  return Result<CommitVersion>::Success(checkpoint_.version);
}
namespace internal {
Result<std::vector<DataPoint>> RecoverSnapshotForTest(const std::filesystem::path& path, Config config) {
  auto opened=Engine::DurableState::Open(path,config);
  if(!opened) return Result<std::vector<DataPoint>>::Failure(opened.error().code,opened.error().message);
  auto resident=opened.value()->memory_.Snapshot();
  for(const auto& info:opened.value()->segments_){auto read=ReadSegment(path,info);
    if(!read)return Result<std::vector<DataPoint>>::Failure(read.error().code,read.error().message);
    resident.insert(resident.end(),read.value().begin(),read.value().end());}
  std::sort(resident.begin(),resident.end(),[](const auto& a,const auto& b){
    return std::tie(a.timestamp,a.series_id)<std::tie(b.timestamp,b.series_id);});
  return Result<std::vector<DataPoint>>::Success(std::move(resident));
}
}
} // namespace tsdb
