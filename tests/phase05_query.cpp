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
  fs::remove_all(root);std::cout<<"phase05_query passed\n";
}
