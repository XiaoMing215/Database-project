#include <tsdb/engine.h>
#include "manifest.h"
#include "segment_index.h"
#include <algorithm>
#include <cstdlib>
#include <filesystem>
#include <future>
#include <fstream>
#include <iostream>
#include <sys/resource.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

using namespace tsdb;
namespace fs=std::filesystem;
#define CHECK(x) do { if(!(x)){std::cerr<<__LINE__<<" failed: " #x<<'\n';return 1;} } while(false)

static std::size_t Count(CursorPtr<DataPoint>& cursor){
  std::size_t count=0;
  for(;;){auto next=cursor->Next();if(!next)return SIZE_MAX;
    if(!next.value())return count;++count;}
}
static std::vector<DataPoint> Points(int first,int last){
  std::vector<DataPoint> result;
  for(int i=first;i<=last;++i)result.push_back({1,i,double(i)});
  return result;
}

int main(){
  auto root=fs::temp_directory_path()/("tsdb-small-fixes-"+std::to_string(getpid()));
  fs::remove_all(root);
  {
    Config config;
    auto path=root/"reclaim";auto db=Engine::Open(path,config);CHECK(db);
    CHECK(db.value()->WriteBatch(Points(1,400)));
    auto shard=ShardForSeries(1,config);
    auto wal=path/("shard-"+std::to_string(shard))/"WAL"/"wal-0.log";
    auto commit=path/"COMMITLOG"/"commit-0.log";
    auto old_bytes=fs::file_size(wal)+fs::file_size(commit);
    CHECK(db.value()->Flush());
    auto checkpoint=internal::ReadCheckpoint(path,config.shard_count);CHECK(checkpoint);
    CHECK(checkpoint.value().log_generation==1);
    auto next_wal=path/("shard-"+std::to_string(shard))/"WAL"/"wal-1.log";
    CHECK(!fs::exists(wal)&&!fs::exists(commit)&&fs::exists(next_wal));
    CHECK(fs::file_size(next_wal)==0);
    CHECK(db.value()->GetMetrics().log_rotations==1);
    CHECK(db.value()->GetMetrics().log_bytes_reclaimed==old_bytes);
    CHECK(db.value()->GetMetrics().log_rotation_failures==0);
    CHECK(db.value()->Put({1,401,401}));db.value().reset();
    auto reopened=Engine::Open(path,config);CHECK(reopened);
    auto scan=reopened.value()->Scan({1},0,402);CHECK(scan&&Count(scan.value())==401);
  }
  {
    Config config;
    for(const char* event:{"before_log_rotation","after_log_rotation_copy","after_log_checkpoint"}){
      auto path=root/(std::string("rotation-crash-")+event);auto child=fork();CHECK(child>=0);
      if(child==0){
        setenv("TSDB_CRASH_AT",event,1);
        auto db=Engine::Open(path,config);if(!db)::_exit(91);
        if(!db.value()->WriteBatch(Points(1,400)))::_exit(92);
        db.value()->Flush();::_exit(93);
      }
      int status=0;CHECK(waitpid(child,&status,0)==child);
      CHECK(WIFEXITED(status)&&WEXITSTATUS(status)==77);
      auto db=Engine::Open(path,config);CHECK(db);
      auto scan=db.value()->Scan({1},0,401);CHECK(scan&&Count(scan.value())==400);
    }
  }
  {
    auto path=root/"flush-snapshot";auto db=Engine::Open(path);CHECK(db);
    CHECK(db.value()->WriteBatch(Points(1,100)));
    auto old=db.value()->Scan({1},0,102);CHECK(old);
    setenv("TSDB_TEST_PAUSE_LOG_ROTATION","1",1);
    auto flushing=std::async(std::launch::async,[&]{return db.value()->Flush();});
    usleep(50000);
    CHECK(db.value()->Put({1,101,101}));
    CHECK(flushing.get());
    unsetenv("TSDB_TEST_PAUSE_LOG_ROTATION");
    CHECK(Count(old.value())==100);
    db.value().reset();
    auto reopened=Engine::Open(path);CHECK(reopened);
    auto scan=reopened.value()->Scan({1},0,102);CHECK(scan&&Count(scan.value())==101);
  }
  {
    Config config{8,1000};config.compaction_trigger_segments=1000;
    auto path=root/"wide-query";auto db=Engine::Open(path,config);CHECK(db);
    for(int i=1;i<=300;++i){CHECK(db.value()->Put({1,i,double(i)}));CHECK(db.value()->Flush());}
    rlimit original{};CHECK(::getrlimit(RLIMIT_NOFILE,&original)==0);
    rlimit limited=original;limited.rlim_cur=std::min<rlim_t>(original.rlim_cur,64);
    CHECK(::setrlimit(RLIMIT_NOFILE,&limited)==0);
    auto scan=db.value()->Scan({1},0,301);
    CHECK(scan&&Count(scan.value())==300);
    CHECK(db.value()->GetMetrics().query_source_bytes_active==0);
    CHECK(::setrlimit(RLIMIT_NOFILE,&original)==0);
    db.value().reset();
    auto reopened=Engine::Open(path,config);CHECK(reopened);
    auto again=reopened.value()->Scan({1},0,301);CHECK(again&&Count(again.value())==300);
  }
  {
    auto path=root/"stale-segment-temp";auto db=Engine::Open(path);CHECK(db);db.value().reset();
    auto temp=path/"shard-0"/"window-0"/"segment-1-0.tsm.tmp";
    fs::create_directories(temp.parent_path());
    {std::ofstream out(temp,std::ios::binary);out<<"incomplete";}
    CHECK(fs::exists(temp));
    auto reopened=Engine::Open(path);CHECK(reopened&&!fs::exists(temp));
  }
  {
    auto path=root/"candidate-budget";auto db=Engine::Open(path);CHECK(db);
    CHECK(db.value()->Put({1,1,1})&&db.value()->Flush());db.value().reset();
    Config limited;
    internal::SegmentInfo sample{"shard-1/window-0/segment-1-0.tsm",1,0,1};
    auto candidate=sizeof(internal::SegmentInfo)+sample.relative_path.native().size();
    auto selected=sizeof(internal::SegmentSeries)+sizeof(internal::BlockRef);
    limited.query_source_bytes=candidate+selected-1;
    limited.query_total_source_bytes=limited.query_source_bytes;
    auto reopened=Engine::Open(path,limited);CHECK(reopened);
    auto scan=reopened.value()->Scan({1},0,2);
    CHECK(!scan&&scan.error().code==ErrorCode::ResourceExhausted);
    CHECK(reopened.value()->GetMetrics().query_source_bytes_active==0);
  }
  fs::remove_all(root);
  std::cout<<"small_remaining_fixes passed\n";
}
