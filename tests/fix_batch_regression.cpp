#include <tsdb/engine.h>
#include "manifest.h"
#include "query.h"
#include "segment.h"
#include <chrono>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <thread>
#include <unistd.h>

using namespace tsdb;
namespace fs=std::filesystem;
using namespace std::chrono_literals;
#define CHECK(x) do { if(!(x)){std::cerr<<__LINE__<<" failed: " #x<<'\n';return 1;} } while(false)

static std::size_t Count(CursorPtr<DataPoint>& cursor){
  std::size_t count=0;
  for(;;){auto next=cursor->Next();if(!next)return SIZE_MAX;
    if(!next.value())return count;++count;}
}
static bool WaitCompactions(Engine& db,std::uint64_t expected){
  auto deadline=std::chrono::steady_clock::now()+4s;
  while(std::chrono::steady_clock::now()<deadline){
    if(db.GetMetrics().automatic_compactions>=expected)return true;
    std::this_thread::sleep_for(10ms);
  }
  return false;
}

int main(){
  auto root=fs::temp_directory_path()/("tsdb-fix-batch-"+std::to_string(getpid()));
  fs::remove_all(root);
  {
    auto path=root/"segment-scan";auto db=Engine::Open(path);CHECK(db);
    std::vector<DataPoint> points;
    for(int i=1;i<=600;++i)points.push_back({1,i,double(i)});
    CHECK(db.value()->WriteBatch(points)&&db.value()->Flush());
    db.value().reset();
    auto recovered=Engine::Open(path);CHECK(recovered);
    auto scan=recovered.value()->Scan({1},0,601);CHECK(scan&&Count(scan.value())==600);
    recovered.value().reset();
    auto checkpoint=internal::ReadCheckpoint(path,8);CHECK(checkpoint);
    auto files=internal::ReadManifest(path,checkpoint.value().generation);
    CHECK(files&&files.value().size()==1);
    std::size_t visited=0;
    auto summary=internal::ScanSegment(path,files.value()[0],[&](const DataPoint& point){
      ++visited;return point.series_id==1&&point.timestamp==static_cast<std::int64_t>(visited);
    });
    CHECK(summary&&summary.value().count==600&&summary.value().min_timestamp==1&&visited==600);
    auto segment_path=path/files.value()[0].relative_path;
    {std::fstream file(segment_path,std::ios::binary|std::ios::in|std::ios::out);
      file.seekg(-1,std::ios::end);char byte=0;file.read(&byte,1);
      file.seekp(-1,std::ios::end);byte^=1;file.write(&byte,1);}
    auto corrupt=Engine::Open(path);CHECK(!corrupt&&corrupt.error().code==ErrorCode::CorruptLog);
  }
  {
    Config config{8,10};auto path=root/"partial-once";
    auto db=Engine::Open(path,config);CHECK(db);
    CHECK(db.value()->WriteBatch(std::vector<DataPoint>{{1,1,1},{1,4,4},{1,5,5}}));
    CHECK(db.value()->Flush());
    CHECK(db.value()->ExpireBefore(4));
    CHECK(WaitCompactions(*db.value(),1));
    CHECK(db.value()->GetMetrics().automatic_compaction_failures==0);
    db.value().reset();
    auto reopened=Engine::Open(path,config);CHECK(reopened);
    std::this_thread::sleep_for(1300ms);
    CHECK(reopened.value()->GetMetrics().automatic_compactions==0);
    CHECK(reopened.value()->ExpireBefore(5));
    CHECK(WaitCompactions(*reopened.value(),1));
    auto now=reopened.value()->Scan({1},0,10);CHECK(now&&Count(now.value())==1);
  }
  {
    Config invalid;invalid.query_total_source_bytes=0;
    auto rejected=Engine::Open(root/"invalid-budget",invalid);
    CHECK(!rejected&&rejected.error().code==ErrorCode::InvalidArgument);
    Config config;
    config.query_total_source_bytes=sizeof(internal::SeriesView)+sizeof(
        std::shared_ptr<const std::array<internal::StoredPoint,internal::kMemBlockPoints>>);
    auto path=root/"query-budget";auto db=Engine::Open(path,config);CHECK(db);
    CHECK(db.value()->Put({1,1,1}));
    auto first=db.value()->Scan({1},0,2);CHECK(first);
    CHECK(db.value()->GetMetrics().query_source_bytes_active==config.query_total_source_bytes);
    auto blocked=db.value()->Scan({1},0,2);
    CHECK(!blocked&&blocked.error().code==ErrorCode::ResourceExhausted);
    CHECK(Count(first.value())==1);
    CHECK(db.value()->GetMetrics().query_source_bytes_active==0);
    auto again=db.value()->Scan({1},0,2);CHECK(again);
    again.value().reset();
    CHECK(db.value()->GetMetrics().query_source_bytes_active==0);
    CHECK(db.value()->Flush());db.value().reset();
    config.query_total_source_bytes=1024*1024;
    auto reopened=Engine::Open(path,config);CHECK(reopened);
    auto aggregate=reopened.value()->Aggregate({1},0,2,2,AggregateOperation::Count);
    CHECK(aggregate&&reopened.value()->GetMetrics().query_source_bytes_active>0);
    auto result=aggregate.value()->Next();
    CHECK(result&&result.value()&&std::get<std::uint64_t>(result.value()->result)==1);
    auto end=aggregate.value()->Next();CHECK(end&&!end.value());
    CHECK(reopened.value()->GetMetrics().query_source_bytes_active==0);
  }
  fs::remove_all(root);
  std::cout<<"fix_batch_regression passed\n";
}
