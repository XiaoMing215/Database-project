#include <tsdb/engine.h>
#include <filesystem>
#include <cstdlib>
#include <barrier>
#include <future>
#include <iostream>
#include <numeric>
#include <unistd.h>

using namespace tsdb;namespace fs=std::filesystem;
#define CHECK(x) do{if(!(x)){std::cerr<<__LINE__<<" failed: " #x<<'\n';return 1;}}while(false)
int main(){
  auto root=fs::temp_directory_path()/("tsdb-phase08-metrics-"+std::to_string(getpid()));
  fs::remove_all(root);auto db=Engine::Open(root);CHECK(db);
  auto empty=db.value()->GetMetrics();
  CHECK(empty.maintenance_queue_wait_ns==0&&empty.maintenance_requests_completed==0);
  SeriesId other=2;while(ShardForSeries(other,Config{})==ShardForSeries(1,Config{}))++other;
  CHECK(db.value()->WriteBatch(std::vector<DataPoint>{{1,1,1},{other,1,2}}));
  auto first=db.value()->GetMetrics();
  CHECK(first.commit_fsync_count==1&&first.commit_log_bytes>0);
  CHECK(std::accumulate(first.shard_fsync_count.begin(),first.shard_fsync_count.end(),0ULL)==2);
  CHECK(std::accumulate(first.shard_wal_bytes.begin(),first.shard_wal_bytes.end(),0ULL)>0);
  CHECK(first.shard_requests[ShardForSeries(1,Config{})]==1);
  CHECK(first.shard_requests[ShardForSeries(other,Config{})]==1);
  CHECK(first.write_validation_reserve_ns>0&&first.write_id_allocation_ns>0);
  CHECK(first.write_prepare_wall_ns>0&&first.write_commit_wall_ns>0&&first.write_apply_publish_ns>0);
  auto measured_query=db.value()->Scan({1},0,2);CHECK(measured_query);measured_query.value()->Close();
  auto query_metrics=db.value()->GetMetrics();
  CHECK(query_metrics.query_capture_ns>0&&query_metrics.peak_active_queries==1&&
        query_metrics.active_queries==0);
  auto invalid=db.value()->WriteBatch(std::vector<DataPoint>{{1,2,1},{1,2,2}});
  CHECK(!invalid&&invalid.error().code==ErrorCode::TimestampNotIncreasing);
  auto second=db.value()->GetMetrics();
  CHECK(second.validation_rejections==1&&second.commit_fsync_count==1);
  CHECK(second.shard_fsync_count==first.shard_fsync_count);
  CHECK(db.value()->ExpireBefore(2));
  auto third=db.value()->GetMetrics();CHECK(third.commit_fsync_count==2);
  CHECK(db.value()->Flush());
  auto flushed=db.value()->GetMetrics();
  CHECK(flushed.maintenance_requests_completed==1&&flushed.maintenance_queue_wait_ns>0);
  CHECK(flushed.flush_operations>=1&&flushed.flush_wall_ns>0);
  CHECK(db.value()->Compact());
  auto compacted=db.value()->GetMetrics();
  CHECK(compacted.maintenance_requests_completed==2);
  CHECK(compacted.maintenance_queue_wait_ns>=flushed.maintenance_queue_wait_ns);
  CHECK(compacted.compaction_operations>=1&&compacted.compaction_wall_ns>0);
  CHECK(db.value()->Put({1,2,3}));
  CHECK(setenv("TSDB_FAIL_CLEAR_PREPARE","1",1)==0);
  auto failed_flush=db.value()->Flush();
  CHECK(unsetenv("TSDB_FAIL_CLEAR_PREPARE")==0);
  CHECK(!failed_flush&&failed_flush.error().code==ErrorCode::PersistenceError);
  auto failed=db.value()->GetMetrics();
  CHECK(failed.maintenance_requests_completed==3);
  CHECK(failed.maintenance_queue_wait_ns>=compacted.maintenance_queue_wait_ns);
  db.value().reset();fs::remove_all(root);

  Config limited;limited.maintenance_queue_limit=1;
  auto queued_root=fs::temp_directory_path()/("tsdb-phase08-queue-"+std::to_string(getpid()));
  fs::remove_all(queued_root);
  auto queued_db=Engine::Open(queued_root,limited);CHECK(queued_db);
  CHECK(setenv("TSDB_TEST_PAUSE_MAINTENANCE","1",1)==0);
  std::barrier start(7);
  std::vector<std::future<Result<CommitVersion>>> requests;
  for(int i=0;i<6;++i)requests.push_back(std::async(std::launch::async,[&]{
    start.arrive_and_wait();return queued_db.value()->Compact();
  }));
  start.arrive_and_wait();
  for(auto& request:requests)CHECK(request.get());
  CHECK(unsetenv("TSDB_TEST_PAUSE_MAINTENANCE")==0);
  auto queued_metrics=queued_db.value()->GetMetrics();
  CHECK(queued_metrics.maintenance_requests_completed==6);
  CHECK(queued_metrics.maintenance_queue_peak==1);
  CHECK(queued_metrics.maintenance_enqueue_wait_ns>=100'000'000);
  queued_db.value().reset();
  Config reopened=limited;reopened.maintenance_queue_limit=2;
  auto changed_limit=Engine::Open(queued_root,reopened);CHECK(changed_limit);
  CHECK(changed_limit.value()->config().maintenance_queue_limit==2);
  changed_limit.value().reset();fs::remove_all(queued_root);
  std::cout<<"phase08_metrics passed\n";
}
