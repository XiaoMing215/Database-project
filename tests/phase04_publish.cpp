#include <tsdb/engine.h>
#include "durable.h"
#include "manifest.h"
#include <cstdlib>
#include <filesystem>
#include <iostream>
#include <thread>
#include <sys/wait.h>
#include <unistd.h>

using namespace tsdb;
namespace fs=std::filesystem;
#define CHECK(x) do{if(!(x)){std::cerr<<__LINE__<<" failed: " #x<<'\n';std::exit(1);}}while(false)
static std::vector<DataPoint> Points(){return {{1,-11,1},{2,-1,2},{1,-1,3},{3,0,4},{1,10,5}};}
static void CheckPoints(const fs::path& path){
  auto actual=internal::RecoverSnapshotForTest(path,Config{8,10});CHECK(actual);
  auto expected=Points();CHECK(actual.value().size()==expected.size());
  for(const auto& e:expected){bool found=false;for(const auto& a:actual.value())
    if(a.series_id==e.series_id&&a.timestamp==e.timestamp&&a.value==e.value)found=true;CHECK(found);}
}
int main(){
  auto root=fs::temp_directory_path()/("tsdb-phase04-"+std::to_string(getpid()));fs::remove_all(root);
  auto normal=root/"normal";auto opened=Engine::Open(normal,Config{8,10});CHECK(opened);
  auto points=Points();CHECK(opened.value()->WriteBatch(points).value()==1);
  CHECK(opened.value()->Flush().value()==1);opened.value().reset();CheckPoints(normal);
  auto checkpoint=internal::ReadCheckpoint(normal,8);CHECK(checkpoint&&checkpoint.value().generation==1);
  CHECK(checkpoint.value().version==1&&checkpoint.value().shard_offsets.size()==8);
  auto files=internal::ReadManifest(normal,1);CHECK(files&&files.value().size()>=3);
  for(const auto& info:files.value())CHECK(fs::exists(normal/info.relative_path));
  for(const auto* event:{"after_segment","before_manifest","after_manifest","before_checkpoint","after_checkpoint"}){
    auto path=root/event;pid_t child=fork();CHECK(child>=0);
    if(child==0){auto db=Engine::Open(path,Config{8,10});if(!db):: _exit(91);
      auto data=Points();if(!db.value()->WriteBatch(data))::_exit(92);
      setenv("TSDB_CRASH_AT",event,1);db.value()->Flush();::_exit(93);}
    int status=0;CHECK(waitpid(child,&status,0)==child&&WIFEXITED(status)&&WEXITSTATUS(status)==77);
    CheckPoints(path);
    auto db=Engine::Open(path,Config{8,10});CHECK(db);
    CHECK(db.value()->Flush().value()==1);db.value().reset();CheckPoints(path);
  }
  // Force five parts for one series in one window. A crash after the first
  // part must replay all nine points exactly once, including the tail.
  Config tiny{8,10};
  tiny.maintenance_point_bytes=2*sizeof(DataPoint);
  tiny.compaction_trigger_segments=16;
  for(const char* event:{"after_segment_part","after_manifest","after_checkpoint"}){
    auto path=root/(std::string("parts-")+event);
    pid_t child=fork();CHECK(child>=0);
    if(child==0){
      auto db=Engine::Open(path,tiny);if(!db)::_exit(91);
      std::vector<DataPoint> data;
      for(int i=0;i<9;++i)data.push_back({42,i,double(i)});
      if(!db.value()->WriteBatch(data))::_exit(92);
      setenv("TSDB_CRASH_AT",event,1);db.value()->Flush();::_exit(93);
    }
    int status=0;CHECK(waitpid(child,&status,0)==child&&WIFEXITED(status)&&WEXITSTATUS(status)==77);
    auto db=Engine::Open(path,tiny);CHECK(db);
    CHECK(db.value()->Flush().value()==1);db.value().reset();
    auto cp=internal::ReadCheckpoint(path,8);CHECK(cp);
    auto parts=internal::ReadManifest(path,cp.value().generation);CHECK(parts&&parts.value().size()==5);
    auto read=Engine::Open(path,Config{8,10});CHECK(read);
    auto cursor=read.value()->Scan({42},0,10);CHECK(cursor);
    for(int i=0;i<9;++i){
      auto p=cursor.value()->Next();
      CHECK(p&&p.value()&&p.value()->timestamp==i&&p.value()->value==double(i));
    }
    auto end=cursor.value()->Next();CHECK(end&&!end.value());
  }
  auto concurrent=Engine::Open(normal,Config{8,10});CHECK(concurrent);
  std::thread writer([&]{for(int t=1;t<=100;++t)CHECK(concurrent.value()->Put({100,t,static_cast<double>(t)}));});
  CHECK(concurrent.value()->Flush());writer.join();concurrent.value().reset();
  auto after=internal::RecoverSnapshotForTest(normal,Config{8,10});
  CHECK(after&&after.value().size()==points.size()+100);
  fs::remove_all(root);std::cout<<"phase04_publish passed\n";
}
