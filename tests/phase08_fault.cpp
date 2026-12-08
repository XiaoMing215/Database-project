#include <tsdb/engine.h>
#include <chrono>
#include <filesystem>
#include <iostream>
#include <vector>
#include <sys/wait.h>
#include <unistd.h>

using namespace tsdb;namespace fs=std::filesystem;
#define CHECK(x) do{if(!(x)){std::cerr<<__LINE__<<" failed: " #x<<'\n';return 1;}}while(false)
int main(){
  auto root=fs::temp_directory_path()/("tsdb-phase08-fault-"+std::to_string(getpid()));
  fs::remove_all(root);
  for(int count:{100,1000,5000}){
    auto path=root/std::to_string(count);pid_t child=fork();CHECK(child>=0);
    if(child==0){auto db=Engine::Open(path);if(!db)::_exit(90);
      std::vector<DataPoint> points;points.reserve(count);
      for(int i=1;i<=count;++i)points.push_back({1,i,static_cast<double>(i)});
      if(!db.value()->WriteBatch(points))::_exit(91);
      setenv("TSDB_CRASH_AT","after_commit",1);
      db.value()->Put({1,count+1,static_cast<double>(count+1)});::_exit(92);}
    int status=0;CHECK(waitpid(child,&status,0)==child&&WIFEXITED(status)&&WEXITSTATUS(status)==77);
    auto begin=std::chrono::steady_clock::now();auto recovered=Engine::Open(path);CHECK(recovered);
    auto recovery_ms=std::chrono::duration<double,std::milli>(std::chrono::steady_clock::now()-begin).count();
    auto scan=recovered.value()->Scan({1},0,count+2);CHECK(scan);
    for(int i=1;i<=count+1;++i){auto next=scan.value()->Next();CHECK(next&&next.value()&&next.value()->timestamp==i);}
    CHECK(!scan.value()->Next().value());
    auto shard=ShardForSeries(1,Config{});
    auto wal=fs::file_size(path/("shard-"+std::to_string(shard))/"WAL"/"wal-0.log");
    CHECK(wal>0);recovered.value().reset();
    std::cout<<"phase08_fault points="<<count+1<<" wal_bytes="<<wal<<" recovery_ms="<<recovery_ms<<'\n';
  }
  fs::remove_all(root);std::cout<<"phase08_fault passed\n";
}
