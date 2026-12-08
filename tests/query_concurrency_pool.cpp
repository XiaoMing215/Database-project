#include <tsdb/engine.h>
#include <chrono>
#include <filesystem>
#include <future>
#include <iostream>
#include <thread>
#include <unistd.h>

using namespace tsdb;
using namespace std::chrono_literals;
namespace fs=std::filesystem;
#define CHECK(x) do{if(!(x)){std::cerr<<__LINE__<<" failed: " #x<<'\n';return 1;}}while(false)

int main(){
  auto root=fs::temp_directory_path()/("tsdb-query-pool-"+std::to_string(getpid()));
  fs::remove_all(root);Config config;config.query_concurrency_limit=1;
  auto db=Engine::Open(root,config);CHECK(db);
  CHECK(db.value()->WriteBatch(std::vector<DataPoint>{{1,1,1},{1,2,2}}));
  CHECK(db.value()->Flush());

  auto first=db.value()->Scan({1},0,3);CHECK(first);
  auto held=db.value()->GetMetrics();CHECK(held.active_queries==1&&held.peak_active_queries==1);
  auto second=std::async(std::launch::async,[&]{return db.value()->Scan({1},0,3);});
  CHECK(second.wait_for(50ms)==std::future_status::timeout);
  first.value()->Close();
  CHECK(second.wait_for(1s)==std::future_status::ready);
  auto second_cursor=second.get();CHECK(second_cursor);
  std::size_t count=0;
  for(;;){auto next=second_cursor.value()->Next();CHECK(next);if(!next.value())break;++count;}
  CHECK(count==2);
  auto released=db.value()->GetMetrics();
  CHECK(released.active_queries==0&&released.peak_active_queries==1);
  CHECK(released.query_permit_wait_ns>=50'000'000);

  auto aggregate=db.value()->Aggregate({1},0,3,3,AggregateOperation::Count);CHECK(aggregate);
  CHECK(db.value()->GetMetrics().active_queries==1);
  aggregate.value().reset();
  CHECK(db.value()->GetMetrics().active_queries==0);
  db.value().reset();

  Config limited=config;limited.query_source_bytes=1;
  auto constrained=Engine::Open(root,limited);CHECK(constrained);
  auto rejected=constrained.value()->Scan({1},0,3);
  CHECK(!rejected&&rejected.error().code==ErrorCode::ResourceExhausted);
  CHECK(constrained.value()->GetMetrics().active_queries==0);
  constrained.value().reset();fs::remove_all(root);
  std::cout<<"query_concurrency_pool passed\n";
}
