#include "fault_runner.h"
#include "manifest.h"
#include <tsdb/engine.h>
#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <set>
#include <tuple>
#include <sys/wait.h>
#include <unistd.h>
#include <vector>

namespace tsdb::test {
namespace {
namespace fs=std::filesystem;
SeriesId FindShard(std::uint32_t shard,std::uint64_t seed){
  for(SeriesId id=seed*1000+1;;++id)if(ShardForSeries(id,Config{8,100})==shard)return id;
}
bool Same(const DataPoint& a,const DataPoint& b){
  return a.series_id==b.series_id&&a.timestamp==b.timestamp&&a.value==b.value;
}
std::uint64_t LogBytes(const fs::path& root){std::uint64_t total=0;std::error_code ec;
  for(fs::recursive_directory_iterator it(root,ec),end;!ec&&it!=end;it.increment(ec))
    if(it->is_regular_file(ec)&&it->path().extension()==".log")total+=it->file_size(ec);
  return total;
}
std::size_t SegmentCount(const fs::path& root){std::size_t total=0;std::error_code ec;
  for(fs::recursive_directory_iterator it(root,ec),end;!ec&&it!=end;it.increment(ec))
    if(it->is_regular_file(ec)&&it->path().extension()==".tsm")++total;
  return total;
}
bool IsWrite(const std::string& event){return event.find("prepare")!=std::string::npos||
  event=="before_commit"||event=="after_commit"||event=="after_apply"||event=="after_publish";}
bool IsExpire(const std::string& event){return event.find("expire")!=std::string::npos;}
bool IsFlush(const std::string& event){return event=="after_segment"||event=="before_manifest"||
  event=="after_manifest"||event=="before_checkpoint"||event=="after_checkpoint";}
bool WriteCommitted(const std::string& event){return event=="after_commit"||
  event=="after_apply"||event=="after_publish";}
} // namespace
FaultResult RunFaultCase(const fs::path& root,const std::string& event,std::uint64_t seed){
  FaultResult outcome;outcome.event=event;outcome.seed=seed;
  const auto fail=[&](std::string reason){outcome.error=std::move(reason);return outcome;};
  const auto path=root/(event+"-"+std::to_string(seed));
  if(fs::exists(path))return fail("case directory exists");
  Config config{8,100};auto id0=FindShard(0,seed),id1=FindShard(1,seed);
  auto opened=Engine::Open(path,config);if(!opened)return fail("cannot create baseline");
  auto& db=*opened.value();
  std::vector<DataPoint> first{{id0,1,11},{id1,1,12}};
  std::vector<DataPoint> second{{id0,2,21},{id1,2,22}};
  if(!db.WriteBatch(first)||!db.Flush()||!db.WriteBatch(second)||!db.Flush())
    return fail("cannot persist baseline");
  opened.value().reset();
  pid_t child=fork();if(child<0)return fail("fork failed");
  if(child==0){auto target=Engine::Open(path,config);if(!target)::_exit(90);
    std::vector<DataPoint> added{{id0,3,31},{id1,3,32}};
    if(IsFlush(event)&&!target.value()->WriteBatch(added))::_exit(91);
    if(IsExpire(event)&&event=="before_expire"){} // fault hook is inside ExpireBefore.
    setenv("TSDB_CRASH_AT",event.c_str(),1);
    if(IsWrite(event))target.value()->WriteBatch(added);
    else if(IsExpire(event))target.value()->ExpireBefore(2);
    else if(IsFlush(event))target.value()->Flush();
    else target.value()->Compact();
    ::_exit(92);
  }
  int status=0;if(waitpid(child,&status,0)!=child||!WIFEXITED(status)||WEXITSTATUS(status)!=77)
    return fail("fault hook did not terminate child");
  outcome.wal_bytes=LogBytes(path);
  auto start=std::chrono::steady_clock::now();auto recovered=Engine::Open(path,config);
  outcome.recovery_ms=std::chrono::duration<double,std::milli>(
      std::chrono::steady_clock::now()-start).count();
  if(!recovered)return fail("recovery open failed: "+recovered.error().message);
  std::vector<DataPoint> expected;
  if(IsExpire(event)&&event!="before_expire")expected=second;
  else {expected=first;expected.insert(expected.end(),second.begin(),second.end());}
  if(IsFlush(event)||WriteCommitted(event)){
    expected.push_back({id0,3,31});expected.push_back({id1,3,32});
  }
  std::sort(expected.begin(),expected.end(),[](const auto& a,const auto& b){
    return std::tie(a.timestamp,a.series_id)<std::tie(b.timestamp,b.series_id);});
  auto scan=recovered.value()->Scan({id0,id1},0,4);
  if(!scan)return fail("scan open failed");
  for(const auto& point:expected){auto next=scan.value()->Next();
    if(!next||!next.value()||!Same(*next.value(),point))return fail("recovery oracle mismatch");
    ++outcome.visible_points;
  }
  auto done=scan.value()->Next();if(!done||done.value())return fail("extra recovered points");
  scan.value()->Close();
  auto stale=recovered.value()->Put({id0,2,99});
  if(stale||stale.error().code!=ErrorCode::TimestampNotIncreasing)
    return fail("recovered timestamp highwater changed");
  auto checkpoint=internal::ReadCheckpoint(path,8);
  if(!checkpoint)return fail("checkpoint unreadable");
  auto manifest=internal::ReadManifest(path,checkpoint.value().generation);
  if(!manifest||manifest.value().size()!=SegmentCount(path))
    return fail("orphan Segment survived recovery");
  outcome.passed=true;return outcome;
}
} // namespace tsdb::test
