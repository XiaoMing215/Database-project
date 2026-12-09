#include <tsdb/engine.h>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <future>
#include <iostream>
#include <set>
#include <thread>
#include <sys/wait.h>
#include <unistd.h>

using namespace tsdb;
namespace fs=std::filesystem;
using namespace std::chrono_literals;
#define CHECK(x) do { if(!(x)){std::cerr<<__LINE__<<" failed: " #x<<'\n';return 1;} } while(false)

namespace {
// MemTable block is 16 points (512 B). soft=8 KiB = 16 blocks, hard=16 KiB = 32 blocks.
// These counts keep the auto-flush / backpressure trigger points aligned with the block size.
constexpr std::size_t kBlocksToSoft = 16;
constexpr std::size_t kBlocksToHard = 32;
constexpr std::size_t kTooLargeSeries = kBlocksToHard + 1;

std::set<SeriesId> SeriesRange(std::size_t n) {
  std::set<SeriesId> ids;
  for (std::size_t i = 1; i <= n; ++i) ids.insert(static_cast<SeriesId>(i));
  return ids;
}
int DrainCount(CursorPtr<DataPoint>& cursor) {
  int count = 0;
  for (;;) {
    auto next = cursor->Next();
    if (!next) return -1;
    if (!next.value()) break;
    ++count;
  }
  return count;
}
}  // namespace

int main(){
  Config config;
  config.memtable_soft_bytes=8*1024;
  config.memtable_hard_bytes=16*1024;
  auto base=fs::temp_directory_path()/("tsdb-auto-flush-"+std::to_string(getpid()));
  fs::remove_all(base);

  // A single batch whose block reservation exceeds hard_bytes is rejected atomically.
  {
    auto too_large=Engine::Open(base/"too-large",config);CHECK(too_large);
    std::vector<DataPoint> big;
    for(std::size_t i=1;i<=kTooLargeSeries;++i)
      big.push_back({static_cast<SeriesId>(i),1,static_cast<double>(i)});
    auto rejected=too_large.value()->WriteBatch(big);
    CHECK(!rejected&&rejected.error().code==ErrorCode::ResourceExhausted);
    CHECK(too_large.value()->GetMetrics().commit_fsync_count==0);
    auto empty=too_large.value()->Scan({1,2,3,4,5},0,2);CHECK(empty);
    CHECK(!empty.value()->Next().value());
    empty.value()->Close();too_large.value().reset();
  }

  // Fill to the hard limit, then the next write blocks on synchronous flush.
  {
    auto active=Engine::Open(base/"active",config);CHECK(active);
    CHECK(setenv("TSDB_TEST_PAUSE_MAINTENANCE","1",1)==0);
    for(std::size_t i=1;i<=kBlocksToHard;++i)
      CHECK(active.value()->Put({static_cast<SeriesId>(i),1,static_cast<double>(i)}));
    CHECK(active.value()->GetMetrics().active_memtable_block_bytes<=config.memtable_hard_bytes);
    auto blocked=std::async(std::launch::async,[&]{
      return active.value()->Put({static_cast<SeriesId>(kTooLargeSeries),1,
                                  static_cast<double>(kTooLargeSeries)});});
    CHECK(blocked.wait_for(50ms)==std::future_status::timeout);
    CHECK(blocked.get());
    CHECK(unsetenv("TSDB_TEST_PAUSE_MAINTENANCE")==0);
    auto metrics=active.value()->GetMetrics();
    CHECK(metrics.automatic_flushes>=1&&metrics.write_backpressure_ns>0);
    CHECK(metrics.active_memtable_block_bytes<=config.memtable_hard_bytes);
    CHECK(active.value()->Flush());
    active.value().reset();
    auto reopened=Engine::Open(base/"active",config);CHECK(reopened);
    auto scan=reopened.value()->Scan(SeriesRange(kTooLargeSeries),0,2);CHECK(scan);
    CHECK(DrainCount(scan.value())==static_cast<int>(kTooLargeSeries));
    scan.value()->Close();reopened.value().reset();
  }

  // Flush failure during backpressure turns fatal; recovery keeps committed points only.
  {
    auto failing=Engine::Open(base/"failing",config);CHECK(failing);
    CHECK(setenv("TSDB_FAIL_CLEAR_PREPARE","1",1)==0);
    CHECK(setenv("TSDB_TEST_PAUSE_MAINTENANCE","1",1)==0);
    for(std::size_t i=1;i<=kBlocksToHard;++i)
      CHECK(failing.value()->Put({static_cast<SeriesId>(i),1,static_cast<double>(i)}));
    auto waiting_on_failure=std::async(std::launch::async,[&]{
      return failing.value()->Put({static_cast<SeriesId>(kTooLargeSeries),1,
                                   static_cast<double>(kTooLargeSeries)});});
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
    auto kept=recovered.value()->Scan(SeriesRange(kTooLargeSeries),0,2);CHECK(kept);
    CHECK(DrainCount(kept.value())==static_cast<int>(kBlocksToHard));
    kept.value()->Close();recovered.value().reset();
  }

  // Crash during flush publication must not lose committed data.
  {
    auto crash_root=base/"crash";
    auto child=fork();CHECK(child>=0);
    if(child==0){
      setenv("TSDB_CRASH_AT","after_manifest",1);
      auto crashing=Engine::Open(crash_root,config);
      if(!crashing)::_exit(90);
      for(std::size_t i=1;i<=kBlocksToSoft+1;++i)
        if(!crashing.value()->Put({static_cast<SeriesId>(i),1,static_cast<double>(i)}))::_exit(90);
      std::this_thread::sleep_for(2s);
      ::_exit(91);
    }
    int status=0;
    CHECK(waitpid(child,&status,0)==child);
    CHECK(WIFEXITED(status)&&WEXITSTATUS(status)==77);
    auto after_crash=Engine::Open(crash_root,config);CHECK(after_crash);
    auto crash_scan=after_crash.value()->Scan(SeriesRange(kBlocksToSoft+1),0,2);CHECK(crash_scan);
    CHECK(DrainCount(crash_scan.value())==static_cast<int>(kBlocksToSoft+1));
    crash_scan.value()->Close();after_crash.value().reset();
  }

  fs::remove_all(base);
  std::cout<<"phase09_auto_flush passed\n";
}
