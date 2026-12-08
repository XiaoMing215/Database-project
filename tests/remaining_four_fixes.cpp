#include <tsdb/engine.h>
#include "manifest.h"
#include <chrono>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <thread>
#include <sys/wait.h>
#include <unistd.h>

using namespace tsdb;
namespace fs=std::filesystem;
using namespace std::chrono_literals;
#define CHECK(x) do { if(!(x)){std::cerr<<__LINE__<<" failed: " #x<<'\n';return 1;} } while(false)

static std::size_t Count(CursorPtr<DataPoint>& cursor){
  std::size_t count=0;
  for(;;){auto next=cursor->Next();if(!next)return SIZE_MAX;if(!next.value())return count;++count;}
}

int main(){
  auto root=fs::temp_directory_path()/("tsdb-remaining-four-"+std::to_string(getpid()));
  fs::remove_all(root);
  {
    auto path=root/"missing-commit";auto db=Engine::Open(path);CHECK(db);
    CHECK(db.value()->Put({1,1,1}));db.value().reset();
    auto log=path/"COMMITLOG"/"commit-0.log";
    fs::rename(log,path/"COMMITLOG"/"commit-0.saved");
    auto missing=Engine::Open(path);CHECK(!missing&&missing.error().code==ErrorCode::CorruptLog);
    fs::rename(path/"COMMITLOG"/"commit-0.saved",log);
    auto recovered=Engine::Open(path);CHECK(recovered);
    auto scan=recovered.value()->Scan({1},0,2);CHECK(scan&&Count(scan.value())==1);
  }
  {
    auto path=root/"checkpointed-log";auto db=Engine::Open(path);CHECK(db);
    CHECK(db.value()->Put({1,1,1})&&db.value()->Flush());db.value().reset();
    auto checkpoint=internal::ReadCheckpoint(path,8);CHECK(checkpoint);
    fs::remove(path/"COMMITLOG"/("commit-"+std::to_string(checkpoint.value().log_generation)+".log"));
    auto recovered=Engine::Open(path);CHECK(recovered);
    CHECK(recovered.value()->Put({1,2,2}));recovered.value().reset();
    auto again=Engine::Open(path);CHECK(again);
    auto scan=again.value()->Scan({1},0,3);CHECK(scan&&Count(scan.value())==2);
  }
  {
    Config config;config.query_file_limit=1;
    Config invalid=config;invalid.query_source_bytes=0;
    auto rejected=Engine::Open(root/"invalid-query-cap",invalid);
    CHECK(!rejected&&rejected.error().code==ErrorCode::InvalidArgument);
    auto path=root/"query-cap";auto db=Engine::Open(path,config);CHECK(db);
    CHECK(db.value()->Put({1,1,1})&&db.value()->Flush());
    auto one=db.value()->Scan({1},0,3);CHECK(one&&Count(one.value())==1);
    CHECK(db.value()->Put({1,2,2})&&db.value()->Flush());
    auto too_many=db.value()->Scan({1},0,3);
    CHECK(!too_many&&too_many.error().code==ErrorCode::ResourceExhausted);
    db.value().reset();
    config.query_file_limit=256;config.query_source_bytes=1;
    auto reopened=Engine::Open(path,config);CHECK(reopened);
    auto too_large=reopened.value()->Scan({1},0,3);
    CHECK(!too_large&&too_large.error().code==ErrorCode::ResourceExhausted);
  }
  {
    Config config{8,10};auto path=root/"auto-compact-crash";
    auto child=fork();CHECK(child>=0);
    if(child==0){
      auto db=Engine::Open(path,config);if(!db)::_exit(91);
      for(int i=1;i<=3;++i)if(!db.value()->Put({1,i,double(i)})||!db.value()->Flush())::_exit(92);
      setenv("TSDB_CRASH_AT","before_compaction_manifest",1);
      if(!db.value()->Put({1,4,4})||!db.value()->Flush())::_exit(93);
      std::this_thread::sleep_for(4s);::_exit(94);
    }
    int status=0;CHECK(waitpid(child,&status,0)==child);
    CHECK(WIFEXITED(status)&&WEXITSTATUS(status)==77);
    auto reopened=Engine::Open(path,config);CHECK(reopened);
    auto scan=reopened.value()->Scan({1},0,10);CHECK(scan&&Count(scan.value())==4);
  }
  {
    Config config{8,10};
    auto path=root/"auto-compact";auto db=Engine::Open(path,config);CHECK(db);
    for(int i=1;i<=4;++i)CHECK(db.value()->Put({1,i,double(i)})&&db.value()->Flush());
    auto deadline=std::chrono::steady_clock::now()+4s;
    while(db.value()->GetMetrics().automatic_compactions<1&&std::chrono::steady_clock::now()<deadline)
      std::this_thread::sleep_for(10ms);
    CHECK(db.value()->GetMetrics().automatic_compactions>=1);
    auto cp=internal::ReadCheckpoint(path,8);CHECK(cp);
    auto files=internal::ReadManifest(path,cp.value().generation);
    CHECK(files&&files.value().size()==1);
    auto old=db.value()->Scan({1},0,10);CHECK(old);
    CHECK(db.value()->ExpireBefore(4));
    deadline=std::chrono::steady_clock::now()+4s;
    while(db.value()->GetMetrics().automatic_compactions<2&&std::chrono::steady_clock::now()<deadline)
      std::this_thread::sleep_for(10ms);
    CHECK(db.value()->GetMetrics().automatic_compactions>=2);
    CHECK(Count(old.value())==4);old.value()->Close();
    auto now=db.value()->Scan({1},0,10);CHECK(now&&Count(now.value())==1);
    db.value().reset();
    auto reopened=Engine::Open(path,config);CHECK(reopened);
    auto persisted=reopened.value()->Scan({1},0,10);CHECK(persisted&&Count(persisted.value())==1);
  }
  {
    auto path=root/"manifest";fs::create_directories(path);
    std::vector<internal::SegmentInfo> files;
    for(int i=0;i<2000;++i)
      files.push_back({"s-"+std::to_string(i)+"-"+std::string(530,'x'),0,0,1});
    CHECK(internal::PublishManifest(path,1,files));
    CHECK(fs::file_size(path/"MANIFEST.1")>1024*1024);
    auto read=internal::ReadManifest(path,1);CHECK(read&&read.value().size()==files.size());
    auto sparse=path/"MANIFEST.2";
    {std::ofstream out(sparse,std::ios::binary);out.seekp(17*1024*1024);out.put('x');}
    auto oversized=internal::ReadManifest(path,2);
    CHECK(!oversized&&oversized.error().code==ErrorCode::CorruptMetadata);
  }
  fs::remove_all(root);
  std::cout<<"remaining_four_fixes passed\n";
}
