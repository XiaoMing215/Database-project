#include <tsdb/engine.h>
#include <cstdlib>
#include <filesystem>
#include <iostream>
#include <sys/wait.h>
#include <unistd.h>

using namespace tsdb;
namespace fs=std::filesystem;
#define CHECK(x) do { if(!(x)){std::cerr<<__LINE__<<" failed: " #x<<'\n';return 1;} } while(false)

static std::size_t Count(Engine& db){
  auto scan=db.Scan({1,2},0,302);
  if(!scan)return SIZE_MAX;
  std::size_t count=0;
  for(;;){auto next=scan.value()->Next();if(!next)return SIZE_MAX;
    if(!next.value())return count;++count;}
}

int main(){
  auto path=fs::temp_directory_path()/("tsdb-streaming-recovery-"+std::to_string(getpid()));
  fs::remove_all(path);
  auto db=Engine::Open(path);CHECK(db);
  for(int timestamp=1;timestamp<=300;++timestamp){
    DataPoint points[]={{1,timestamp,1.0},{2,timestamp,2.0}};
    CHECK(db.value()->WriteBatch(std::span<const DataPoint>(points)));
  }
  db.value().reset();
  auto child=fork();CHECK(child>=0);
  if(child==0){
    setenv("TSDB_CRASH_AT","after_prepare",1);
    auto opened=Engine::Open(path);if(!opened)::_exit(91);
    opened.value()->Put({1,301,3.0});
    ::_exit(92);
  }
  int status=0;CHECK(waitpid(child,&status,0)==child);
  CHECK(WIFEXITED(status)&&WEXITSTATUS(status)==77);
  auto recovered=Engine::Open(path);CHECK(recovered);
  CHECK(Count(*recovered.value())==600);
  CHECK(recovered.value()->Put({1,301,3.0}));
  recovered.value().reset();
  auto again=Engine::Open(path);CHECK(again&&Count(*again.value())==601);
  again.value().reset();
  Config limited;limited.memtable_soft_bytes=8*1024;limited.memtable_hard_bytes=8*1024;
  auto bounded=Engine::Open(path,limited);
  CHECK(!bounded&&bounded.error().code==ErrorCode::ResourceExhausted);
  fs::remove_all(path);
  std::cout<<"phase09_streaming_recovery passed\n";
}
