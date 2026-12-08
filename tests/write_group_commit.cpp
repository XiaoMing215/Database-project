#include <tsdb/engine.h>
#include <atomic>
#include <cstdlib>
#include <filesystem>
#include <future>
#include <iostream>
#include <set>
#include <thread>
#include <unistd.h>

using namespace tsdb;
namespace fs=std::filesystem;
#define CHECK(x) do{if(!(x)){std::cerr<<__LINE__<<" failed: " #x<<'\n';return 1;}}while(false)

static std::size_t Count(Engine& db,const std::set<SeriesId>& ids){
  auto scan=db.Scan(ids,0,100);if(!scan)return SIZE_MAX;std::size_t count=0;
  for(;;){auto next=scan.value()->Next();if(!next)return SIZE_MAX;
    if(!next.value())return count;++count;}
}
static std::vector<SeriesId> DistinctShards(const Config& config,std::size_t count){
  std::vector<SeriesId> result;std::set<std::uint32_t> shards;
  for(SeriesId id=1;result.size()<count;++id)
    if(shards.insert(ShardForSeries(id,config)).second)result.push_back(id);
  return result;
}
static std::vector<Result<CommitVersion>> ConcurrentPuts(
    Engine& db,const std::vector<SeriesId>& ids,std::int64_t timestamp){
  std::atomic<bool> start=false;std::vector<std::future<Result<CommitVersion>>> futures;
  for(auto id:ids)futures.push_back(std::async(std::launch::async,[&db,&start,id,timestamp]{
    while(!start.load(std::memory_order_acquire))std::this_thread::yield();
    return db.Put({id,timestamp,double(id)});
  }));
  start.store(true,std::memory_order_release);std::vector<Result<CommitVersion>> results;
  for(auto& future:futures)results.push_back(future.get());return results;
}

int main(){
  auto root=fs::temp_directory_path()/("tsdb-write-group-"+std::to_string(getpid()));
  fs::remove_all(root);
  Config config;config.write_group_wait_us=50000;config.write_group_max=64;
  {
    auto path=root/"group";auto db=Engine::Open(path,config);CHECK(db);
    std::vector<SeriesId> ids;for(SeriesId id=100;id<116;++id)ids.push_back(id);
    setenv("TSDB_TEST_PREPARE_DELAY_MS","50",1);
    auto results=ConcurrentPuts(*db.value(),ids,1);
    unsetenv("TSDB_TEST_PREPARE_DELAY_MS");
    for(const auto& result:results)CHECK(result);
    auto metrics=db.value()->GetMetrics();
    CHECK(metrics.max_write_group_size>=8);
    CHECK(metrics.commit_fsync_count<ids.size());
    CHECK(metrics.grouped_write_requests==ids.size());
    CHECK(metrics.max_parallel_shard_prepares>=2);
    std::uint64_t shard_fsyncs=0;for(auto value:metrics.shard_fsync_count)shard_fsyncs+=value;
    CHECK(shard_fsyncs<=config.shard_count);
    std::set<SeriesId> selected(ids.begin(),ids.end());CHECK(Count(*db.value(),selected)==ids.size());
    db.value().reset();auto reopened=Engine::Open(path,config);CHECK(reopened);
    CHECK(Count(*reopened.value(),selected)==ids.size());
  }
  {
    auto path=root/"parallel-shards";auto db=Engine::Open(path,config);CHECK(db);
    auto ids=DistinctShards(config,4);std::vector<DataPoint> points;
    for(auto id:ids)points.push_back({id,1,double(id)});
    setenv("TSDB_TEST_PREPARE_DELAY_MS","75",1);
    auto written=db.value()->WriteBatch(points);unsetenv("TSDB_TEST_PREPARE_DELAY_MS");
    CHECK(written);CHECK(db.value()->GetMetrics().max_parallel_shard_prepares>=2);
  }
  {
    auto path=root/"reservation-order";auto db=Engine::Open(path,config);CHECK(db);
    auto first=std::async(std::launch::async,[&]{return db.value()->Put({7,2,2});});
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
    auto second=std::async(std::launch::async,[&]{return db.value()->Put({7,1,1});});
    auto accepted=first.get();auto rejected=second.get();CHECK(accepted);
    CHECK(!rejected&&rejected.error().code==ErrorCode::TimestampNotIncreasing);
    CHECK(db.value()->GetMetrics().commit_fsync_count==1);
    CHECK(db.value()->Put({7,3,3}));
  }
  {
    auto path=root/"group-commit-failure";auto db=Engine::Open(path,config);CHECK(db);
    std::vector<SeriesId> ids;for(SeriesId id=200;id<208;++id)ids.push_back(id);
    setenv("TSDB_FAIL_SYNC_AT","commit",1);auto results=ConcurrentPuts(*db.value(),ids,1);
    unsetenv("TSDB_FAIL_SYNC_AT");
    for(const auto& result:results)CHECK(!result&&result.error().code==ErrorCode::OutcomeUnknown);
    db.value().reset();auto reopened=Engine::Open(path,config);CHECK(reopened);
    std::set<SeriesId> selected(ids.begin(),ids.end());auto count=Count(*reopened.value(),selected);
    CHECK(count==0||count==ids.size());
  }
  {
    auto path=root/"parallel-prepare-failure";auto db=Engine::Open(path,config);CHECK(db);
    auto ids=DistinctShards(config,4);std::vector<DataPoint> points;
    for(auto id:ids)points.push_back({id,1,double(id)});
    setenv("TSDB_FAIL_SYNC_AT","prepare",1);auto failed=db.value()->WriteBatch(points);
    unsetenv("TSDB_FAIL_SYNC_AT");
    CHECK(!failed&&failed.error().code==ErrorCode::PersistenceError);
    auto fatal=db.value()->Put({999,1,1});CHECK(!fatal&&fatal.error().code==ErrorCode::Fatal);
    db.value().reset();auto reopened=Engine::Open(path,config);CHECK(reopened);
    std::set<SeriesId> selected(ids.begin(),ids.end());CHECK(Count(*reopened.value(),selected)==0);
  }
  {
    auto path=root/"expire-barrier";auto db=Engine::Open(path,config);CHECK(db);
    auto before=std::async(std::launch::async,[&]{return db.value()->Put({1,9,9});});
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
    auto expire=std::async(std::launch::async,[&]{return db.value()->ExpireBefore(10);});
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
    auto after=std::async(std::launch::async,[&]{return db.value()->Put({2,9,9});});
    CHECK(before.get());CHECK(expire.get());auto rejected=after.get();
    CHECK(!rejected&&rejected.error().code==ErrorCode::BelowExpireCutoff);
    CHECK(Count(*db.value(),{1,2})==0);
  }
  fs::remove_all(root);std::cout<<"write_group_commit passed\n";
}
