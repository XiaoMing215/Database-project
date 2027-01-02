#include <tsdb/engine.h>
#include "manifest.h"
#include "segment.h"
#include <filesystem>
#include <iostream>
#include <string_view>
#include <sys/wait.h>
#include <unistd.h>

using namespace tsdb;
namespace fs=std::filesystem;
#define CHECK(x) do { if(!(x)){std::cerr<<__LINE__<<" failed: " #x<<'\n';return 1;} } while(false)
static std::size_t Count(CursorPtr<DataPoint>& cursor){std::size_t n=0;
  for(;;){auto next=cursor->Next();if(!next)std::exit(2);if(!next.value())break;++n;}return n;}
static std::size_t Files(const fs::path& path){std::size_t n=0;
  for(const auto& x:fs::recursive_directory_iterator(path))
    if(x.is_regular_file()&&x.path().extension()==".tsm")++n;return n;}
static bool Seed(const fs::path& path){auto db=Engine::Open(path,Config{8,10});if(!db)return false;
  if(!db.value()->Put({1,1,1})||!db.value()->Flush())return false;
  if(!db.value()->WriteBatch(std::vector<DataPoint>{{1,3,3},{1,7,7}})||!db.value()->Flush())return false;
  if(!db.value()->WriteBatch(std::vector<DataPoint>{{1,11,2},{1,13,4}})||!db.value()->Flush())return false;
  return true;}
int main(){
  auto root=fs::temp_directory_path()/("tsdb-phase07-reclaim-"+std::to_string(getpid()));fs::remove_all(root);
  auto partial=root/"partial";CHECK(Seed(partial));
  auto db=Engine::Open(partial,Config{8,10});CHECK(db);
  auto old=db.value()->Scan({1},0,20);CHECK(old);
  CHECK(db.value()->ExpireBefore(5));CHECK(db.value()->Compact());
  auto partial_cp=internal::ReadCheckpoint(partial,8);CHECK(partial_cp);
  auto partial_files=internal::ReadManifest(partial,partial_cp.value().generation);
  CHECK(partial_files&&partial_files.value().size()==2);
  for(const auto& info:partial_files.value())if(info.window==0){
    auto kept=internal::ReadSegment(partial,info);
    CHECK(kept&&kept.value().size()==1&&kept.value()[0].timestamp==7);
  }
  auto now=db.value()->Scan({1},0,20);CHECK(now&&Count(now.value())==3);
  CHECK(Count(old.value())==5);old.value()->Close();now.value()->Close();
  CHECK(db.value()->ExpireBefore(10));CHECK(db.value()->Compact());
  auto cp=internal::ReadCheckpoint(partial,8);CHECK(cp);
  auto manifest=internal::ReadManifest(partial,cp.value().generation);
  CHECK(manifest&&manifest.value().size()==1&&manifest.value()[0].window==1);
  db.value().reset();
  auto reopened=Engine::Open(partial,Config{8,10});CHECK(reopened);
  auto rejected=reopened.value()->Put({1,3,99});
  CHECK(!rejected&&rejected.error().code==ErrorCode::BelowExpireCutoff);
  CHECK(reopened.value()->Put({1,12,99}).error().code==ErrorCode::TimestampNotIncreasing);
  CHECK(reopened.value()->Put({1,14,5}));
  reopened.value().reset();
  auto all_expired=root/"all";CHECK(Seed(all_expired));
  auto full=Engine::Open(all_expired,Config{8,10});CHECK(full);
  CHECK(full.value()->ExpireBefore(20));CHECK(full.value()->Compact());
  full.value().reset();
  auto again=Engine::Open(all_expired,Config{8,10});CHECK(again);
  auto last=again.value()->Scan({1},0,30);CHECK(last&&Count(last.value())==0);
  CHECK(again.value()->Put({1,20,1}));
  again.value().reset();

  Config tiny{8,10};tiny.maintenance_point_bytes=sizeof(DataPoint);
  tiny.compaction_trigger_segments=16;
  auto split=root/"split";CHECK(Seed(split));
  {
    auto engine=Engine::Open(split,tiny);CHECK(engine);
    auto pinned=engine.value()->Scan({1},0,20);CHECK(pinned);
    CHECK(engine.value()->ExpireBefore(2));CHECK(engine.value()->Compact());
    CHECK(Count(pinned.value())==5);
    auto split_cp=internal::ReadCheckpoint(split,8);CHECK(split_cp);
    auto parts=internal::ReadManifest(split,split_cp.value().generation);
    CHECK(parts&&parts.value().size()==3);
    for(const auto& part:parts.value())if(part.window==0){
      auto points=internal::ReadSegment(split,part);
      CHECK(points&&points.value().size()==1&&points.value()[0].timestamp>=2);
    }
  }
  {
    auto engine=Engine::Open(split,Config{8,10});CHECK(engine);
    auto kept=engine.value()->Scan({1},0,20);CHECK(kept);
    for(int t:{3,7,11,13}){
      auto p=kept.value()->Next();CHECK(p&&p.value()&&p.value()->timestamp==t);
    }
    CHECK(Count(kept.value())==0);
  }
  for(const char* event:{"after_segment_part","before_compaction_output","after_compaction_output",
      "before_compaction_manifest","after_compaction_manifest","after_compaction_checkpoint",
      "before_reclaim_delete","after_reclaim_delete"}){
    auto path=root/event;CHECK(Seed(path));
    pid_t child=fork();CHECK(child>=0);
    if(child==0){auto opened=Engine::Open(path,tiny);if(!opened)::_exit(90);
      setenv("TSDB_CRASH_AT",event,1);opened.value()->Compact();::_exit(91);}
    int status=0;CHECK(waitpid(child,&status,0)==child&&WIFEXITED(status)&&WEXITSTATUS(status)==77);
    auto recovered=Engine::Open(path,Config{8,10});CHECK(recovered);
    auto scan=recovered.value()->Scan({1},0,20);CHECK(scan&&Count(scan.value())==5);
    auto checkpoint=internal::ReadCheckpoint(path,8);CHECK(checkpoint);
    auto files=internal::ReadManifest(path,checkpoint.value().generation);CHECK(files);
    CHECK(Files(path)==files.value().size());
    recovered.value().reset();
  }
  fs::remove_all(root);std::cout<<"phase07_reclaim passed\n";
}
