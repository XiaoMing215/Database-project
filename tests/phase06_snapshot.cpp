#include <tsdb/engine.h>
#include "phase02_internal.h"
#include "query.h"
#include <filesystem>
#include <iostream>
#include <limits>
#include <vector>
#include <unistd.h>

using namespace tsdb;namespace fs=std::filesystem;
#define CHECK(x) do{if(!(x)){std::cerr<<__LINE__<<" failed: " #x<<'\n';return 1;}}while(false)
static std::vector<DataPoint> Drain(CursorPtr<DataPoint>& cursor){std::vector<DataPoint> points;
  for(;;){auto next=cursor->Next();if(!next)std::exit(2);if(!next.value())break;
    points.push_back(*next.value());}return points;}
int main(){
  auto root=fs::temp_directory_path()/("tsdb-phase06-snapshot-"+std::to_string(getpid()));fs::remove_all(root);
  auto db=Engine::Open(root,Config{8,10});CHECK(db);
  CHECK(db.value()->ExpireBefore(std::numeric_limits<std::int64_t>::min()).value()==0);
  std::vector<DataPoint> initial{{1,1,1},{2,2,2},{1,11,3}};
  CHECK(db.value()->WriteBatch(initial).value()==1);
  auto old=db.value()->Scan({1,2},0,20);CHECK(old);
  auto old_aggregate=db.value()->Aggregate({1,2},0,20,10,AggregateOperation::Count);CHECK(old_aggregate);
  CHECK(db.value()->ExpireBefore(10).value()==2);
  CHECK(db.value()->ExpireBefore(10).value()==2);
  auto regressed=db.value()->ExpireBefore(9);CHECK(!regressed&&regressed.error().code==ErrorCode::CutoffRegression);
  auto below=db.value()->Put({3,9,3});CHECK(!below&&below.error().code==ErrorCode::BelowExpireCutoff);
  CHECK(db.value()->Put({3,10,4}).value()==3);
  auto newer=db.value()->Scan({1,2,3},0,20);CHECK(newer);
  auto new_points=Drain(newer.value());CHECK(new_points.size()==2);
  CHECK(new_points[0].timestamp==10&&new_points[1].timestamp==11);
  CHECK(db.value()->Flush());
  auto old_points=Drain(old.value());CHECK(old_points.size()==3);
  CHECK(old_points[0].timestamp==1&&old_points[1].timestamp==2&&old_points[2].timestamp==11);
  int old_buckets=0;for(;;){auto next=old_aggregate.value()->Next();CHECK(next);
    if(!next.value())break;++old_buckets;}CHECK(old_buckets==3);
  old.value()->Close();old_aggregate.value()->Close();db.value().reset();
  auto reopened=Engine::Open(root,Config{8,10});CHECK(reopened);
  auto after=reopened.value()->Scan({1,2,3},0,20);CHECK(after&&Drain(after.value()).size()==2);
  CHECK(reopened.value()->ExpireBefore(10).value()==2);
  auto old_write=reopened.value()->Put({4,9,1});CHECK(!old_write&&old_write.error().code==ErrorCode::BelowExpireCutoff);
  reopened.value().reset();fs::remove_all(root);
  internal::CommitCoordinator memory(Config{});
  DataPoint held{9,1,1};CHECK(memory.Submit(std::span<const DataPoint>(&held,1)));
  auto views=memory.Capture({9});std::weak_ptr<const std::array<internal::StoredPoint,internal::kMemBlockPoints>> weak=views[0].blocks[0];
  internal::QuerySources sources;sources.memory=std::move(views);
  auto cursor=internal::MakeScanCursor(std::move(sources),0,2);CHECK(cursor);
  memory.ClearThrough(1);CHECK(!weak.expired());
  cursor.value()->Close();CHECK(weak.expired());
  std::cout<<"phase06_snapshot passed\n";
}
