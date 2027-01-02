#include <tsdb/engine.h>
#include "reference_model.h"
#include <filesystem>
#include <iostream>
#include <unistd.h>

using namespace tsdb;namespace fs=std::filesystem;
#define CHECK(x) do{if(!(x)){std::cerr<<__LINE__<<" failed: " #x<<'\n';return 1;}}while(false)
int main(){
  auto root=fs::temp_directory_path()/("tsdb-phase05-"+std::to_string(getpid()));fs::remove_all(root);
  auto opened=Engine::Open(root,Config{8,10});CHECK(opened);ReferenceModel model;
  std::vector<DataPoint> points{{1,-5,1},{2,-5,2},{1,0,3},{2,4,4},{1,10,5},{2,14,6}};
  CHECK(opened.value()->WriteBatch(points));CHECK(model.WriteBatch(points));
  auto scan=opened.value()->Scan({1,2},-5,15);CHECK(scan);
  CHECK(opened.value()->Put({1,20,7}));
  auto expected=model.Scan({1,2},-5,15).value();
  for(const auto& point:expected){auto next=scan.value()->Next();CHECK(next&&next.value());
    CHECK(next.value()->timestamp==point.timestamp&&next.value()->series_id==point.series_id&&next.value()->value==point.value);}
  CHECK(!scan.value()->Next().value());scan.value()->Close();CHECK(!scan.value()->Next().value());
  CHECK(opened.value()->Flush());opened.value().reset();
  auto reopened=Engine::Open(root,Config{8,10});CHECK(reopened);
  for(auto op:{AggregateOperation::Count,AggregateOperation::Sum,AggregateOperation::Min,
               AggregateOperation::Max,AggregateOperation::Avg}){
    auto expected_buckets=model.Aggregate({1,2},-5,15,10,op).value();
    auto result=reopened.value()->Aggregate({1,2},-5,15,10,op);CHECK(result);
    for(const auto& bucket:expected_buckets){auto next=result.value()->Next();CHECK(next&&next.value());
      CHECK(next.value()->series_id==bucket.series_id&&next.value()->bucket_start==bucket.bucket_start&&
            next.value()->bucket_end==bucket.bucket_end&&next.value()->result==bucket.result);}
    CHECK(!result.value()->Next().value());
  }
  CHECK(model.Put({1,20,7}));
  CHECK(reopened.value()->Put({1,21,8}));CHECK(model.Put({1,21,8}));
  CHECK(reopened.value()->Flush());
  auto combined=reopened.value()->Aggregate({1,2},-5,25,10,AggregateOperation::Count);
  auto combined_expected=model.Aggregate({1,2},-5,25,10,AggregateOperation::Count).value();
  CHECK(combined);
  for(const auto& bucket:combined_expected){auto next=combined.value()->Next();CHECK(next&&next.value());
    CHECK(next.value()->series_id==bucket.series_id&&next.value()->bucket_start==bucket.bucket_start&&
          next.value()->result==bucket.result);}
  CHECK(!combined.value()->Next().value());
  auto empty=reopened.value()->Scan({1},0,0);CHECK(empty&&!empty.value()->Next().value());
  auto invalid=reopened.value()->Aggregate({1},10,9,1,AggregateOperation::Count);
  CHECK(!invalid&&invalid.error().code==ErrorCode::InvalidArgument);
  {
    // More block keys at the same timestamp than will fit in a page.
    // No future page may consult a new manifest after expiry/compaction.
    Config cfg{1,100000};cfg.query_source_bytes=144*1024;
    cfg.compaction_trigger_segments=32;
    auto path=root/"paged";
    auto engine=Engine::Open(path,cfg);CHECK(engine);
    std::set<SeriesId> ids;
    for(SeriesId id=1;id<=1100;++id)ids.insert(id);
    for(int batch=0;batch<3;++batch){
      std::vector<DataPoint> data;
      for(int t=4*batch;t<4*batch+4;++t)for(auto id:ids)data.push_back({id,t,double(id+t)});
      CHECK(engine.value()->WriteBatch(data));CHECK(engine.value()->Flush());
    }
    CHECK(engine.value()->Put({1,12,13}));
    auto old=engine.value()->Scan(ids,2,13);CHECK(old);
    auto agg=engine.value()->Aggregate(ids,2,12,10,AggregateOperation::Count);CHECK(agg);
    CHECK(engine.value()->ExpireBefore(7));CHECK(engine.value()->Compact());
    for(int t=2;t<12;++t)for(auto id:ids){
      auto x=old.value()->Next();CHECK(x&&x.value());
      CHECK(x.value()->timestamp==t&&x.value()->series_id==id&&x.value()->value==double(id+t));
    }
    auto tail=old.value()->Next();CHECK(tail&&tail.value()&&tail.value()->timestamp==12);
    auto eof=old.value()->Next();CHECK(eof&&!eof.value());
    for(auto id:ids){
      auto x=agg.value()->Next();CHECK(x&&x.value()&&x.value()->series_id==id);
      CHECK(std::get<std::uint64_t>(x.value()->result)==10);
    }
    auto done=agg.value()->Next();CHECK(done&&!done.value());
    CHECK(engine.value()->GetMetrics().query_source_bytes_active==0);
    auto sparse=engine.value()->Scan({2,399,777,1099},0,12);CHECK(sparse);
    auto x=sparse.value()->Next();CHECK(x&&x.value()&&x.value()->timestamp==7);
    sparse.value()->Close();
    CHECK(engine.value()->GetMetrics().query_source_bytes_active==0);
  }
  {
    // Only the two smallest files merge, so the merged block spans a
    // separately stored middle range of the very same series.
    Config cfg{1,1000};cfg.compaction_max_input_bytes=1024;
    auto engine=Engine::Open(root/"interleaved",cfg);CHECK(engine);
    for(int i:{0,3,306}){
      std::vector<DataPoint> data;
      for(int t=i;t<i+(i==3?303:3);++t)data.push_back({7,t,double(t)});
      CHECK(engine.value()->WriteBatch(data));CHECK(engine.value()->Flush());
    }
    CHECK(engine.value()->Compact());
    auto c=engine.value()->Scan({7},1,309);CHECK(c);
    for(int t=1;t<309;++t){
      auto p=c.value()->Next();CHECK(p&&p.value()&&p.value()->timestamp==t&&p.value()->value==t);
    }
    auto end=c.value()->Next();CHECK(end&&!end.value());
    CHECK(engine.value()->GetMetrics().query_source_bytes_active==0);
  }
  fs::remove_all(root);std::cout<<"phase05_query passed\n";
}
