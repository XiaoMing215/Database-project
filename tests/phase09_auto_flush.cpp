#include <tsdb/engine.h>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <future>
#include <iostream>
#include <thread>
#include <sys/wait.h>
#include <unistd.h>

using namespace tsdb;
namespace fs=std::filesystem;
using namespace std::chrono_literals;
#define CHECK(x) do { if(!(x)){std::cerr<<__LINE__<<" failed: " #x<<'\n';return 1;} } while(false)

int main(){
  Config config;
  config.memtable_soft_bytes=8*1024;
  config.memtable_hard_bytes=16*1024;
  auto base=fs::temp_directory_path()/("tsdb-auto-flush-"+std::to_string(getpid()));
  fs::remove_all(base);

  auto too_large=Engine::Open(base/"too-large",config);CHECK(too_large);
  auto rejected=too_large.value()->WriteBatch(std::vector<DataPoint>{{1,1,1},{2,1,2},{3,1,3}});
  CHECK(!rejected&&rejected.error().code==ErrorCode::ResourceExhausted);
  CHECK(too_large.value()->GetMetrics().commit_fsync_count==0);
  auto empty=too_large.value()->Scan({1,2,3},0,2);CHECK(empty);
  CHECK(!empty.value()->Next().value());
  empty.value()->Close();too_large.value().reset();

  auto active=Engine::Open(base/"active",config);CHECK(active);
  CHECK(setenv("TSDB_TEST_PAUSE_MAINTENANCE","1",1)==0);
  CHECK(active.value()->Put({1,1,1}));
  CHECK(active.value()->Put({2,1,2}));
  CHECK(active.value()->GetMetrics().active_memtable_block_bytes<=config.memtable_hard_bytes);
  auto blocked=std::async(std::launch::async,[&]{return active.value()->Put({3,1,3});});
  CHECK(blocked.wait_for(50ms)==std::future_status::timeout);
  CHECK(blocked.get());
  CHECK(unsetenv("TSDB_TEST_PAUSE_MAINTENANCE")==0);
  auto metrics=active.value()->GetMetrics();
  CHECK(metrics.automatic_flushes>=1&&metrics.write_backpressure_ns>0);
  CHECK(metrics.active_memtable_block_bytes<=config.memtable_hard_bytes);
  CHECK(active.value()->Flush());
  active.value().reset();
  auto reopened=Engine::Open(base/"active",config);CHECK(reopened);
  auto scan=reopened.value()->Scan({1,2,3},0,2);CHECK(scan);
  int count=0;
  for(;;){auto next=scan.value()->Next();CHECK(next);if(!next.value())break;++count;}
  CHECK(count==3);scan.value()->Close();reopened.value().reset();

  auto failing=Engine::Open(base/"failing",config);CHECK(failing);
  CHECK(setenv("TSDB_FAIL_CLEAR_PREPARE","1",1)==0);
  CHECK(setenv("TSDB_TEST_PAUSE_MAINTENANCE","1",1)==0);
  CHECK(failing.value()->Put({4,1,4}));
  CHECK(failing.value()->Put({5,1,5}));
  auto waiting_on_failure=std::async(std::launch::async,[&]{return failing.value()->Put({6,1,6});});
  CHECK(waiting_on_failure.wait_for(50ms)==std::future_status::timeout);
  CHECK(waiting_on_failure.wait_for(2s)==std::future_status::ready);
  auto fatal=waiting_on_failure.get();
  CHECK(!fatal&&fatal.error().code==ErrorCode::Fatal);
  CHECK(unsetenv("TSDB_FAIL_CLEAR_PREPARE")==0);
  CHECK(unsetenv("TSDB_TEST_PAUSE_MAINTENANCE")==0);
  CHECK(failing.value()->GetMetrics().automatic_flushes>=1);
  CHECK(failing.value()->GetMetrics().automatic_flush_failures==1);
  failing.value().reset();
  auto recovered=Engine::Open(base/"failing",config);CHECK(recovered);
  auto kept=recovered.value()->Scan({4,5,6},0,3);CHECK(kept);
  int recovered_count=0;
  for(;;){auto next=kept.value()->Next();CHECK(next);if(!next.value())break;++recovered_count;}
  CHECK(recovered_count==2);
  kept.value()->Close();recovered.value().reset();

  auto crash_root=base/"crash";
  auto child=fork();CHECK(child>=0);
  if(child==0){
    setenv("TSDB_CRASH_AT","after_manifest",1);
    auto crashing=Engine::Open(crash_root,config);
    if(!crashing||!crashing.value()->Put({7,1,7}))::_exit(90);
    std::this_thread::sleep_for(2s);
    ::_exit(91);
  }
  int status=0;
  CHECK(waitpid(child,&status,0)==child);
  CHECK(WIFEXITED(status)&&WEXITSTATUS(status)==77);
  auto after_crash=Engine::Open(crash_root,config);CHECK(after_crash);
  auto crash_scan=after_crash.value()->Scan({7},0,2);CHECK(crash_scan);
  auto committed=crash_scan.value()->Next();
  CHECK(committed&&committed.value()&&committed.value()->value==7);
  auto end=crash_scan.value()->Next();CHECK(end&&!end.value());
  crash_scan.value()->Close();after_crash.value().reset();
  fs::remove_all(base);
  std::cout<<"phase09_auto_flush passed\n";
}
