#include <tsdb/engine.h>
#include "compaction.h"
#include "manifest.h"
#include <filesystem>
#include <iostream>
#include <thread>
#include <unistd.h>

using namespace tsdb;
namespace fs=std::filesystem;
#define CHECK(x) do { if(!(x)){std::cerr<<__LINE__<<" failed: " #x<<'\n';return 1;} } while(false)
static std::vector<DataPoint> Drain(CursorPtr<DataPoint>& cursor){
  std::vector<DataPoint> result;
  for(;;){auto next=cursor->Next();if(!next)std::exit(2);if(!next.value())break;result.push_back(*next.value());}
  return result;
}
static std::size_t CountFiles(const fs::path& root){
  std::size_t n=0;for(const auto& entry:fs::recursive_directory_iterator(root))
    if(entry.is_regular_file()&&entry.path().extension()==".tsm")++n;
  return n;
}
int main(){
  Config config{8,10};
  std::vector<internal::SegmentInfo> sample{{"a",0,0,1},{"b",0,0,2},{"c",0,1,1},{"d",1,0,1}};
  auto planned=internal::PlanCompactions(".",sample,0,config);
  CHECK(planned.size()==1&&planned[0].inputs.size()==2&&planned[0].shard==0&&planned[0].window==0);
  planned=internal::PlanCompactions(".",sample,5,config);
  CHECK(planned.size()==2);
  for(const auto& task:planned)for(const auto& input:task.inputs)
    CHECK(input.shard==task.shard&&input.window==task.window);
  internal::CompactionTask invalid{0,0,{sample[0],sample[2]},0,false};
  auto invalid_result=internal::RunCompaction("/tmp",config,invalid,3,0);
  CHECK(!invalid_result&&invalid_result.error().code==ErrorCode::InvalidArgument);

  auto root=fs::temp_directory_path()/("tsdb-phase07-compact-"+std::to_string(getpid()));
  fs::remove_all(root);
  auto db=Engine::Open(root,config);CHECK(db);
  CHECK(db.value()->WriteBatch(std::vector<DataPoint>{{1,0,1},{1,1,2},{2,2,4}}));
  CHECK(db.value()->Flush());
  CHECK(db.value()->WriteBatch(std::vector<DataPoint>{{1,3,5},{2,4,7}}));
  CHECK(db.value()->Flush());
  CHECK(db.value()->WriteBatch(std::vector<DataPoint>{{1,10,3},{1,11,6}}));
  CHECK(db.value()->Flush());
  auto old=db.value()->Scan({1,2},0,20);CHECK(old);
  auto before=db.value()->Scan({1,2},0,20);CHECK(before);
  auto model=Drain(before.value());CHECK(model.size()==7);
  auto cp=internal::ReadCheckpoint(root,8);CHECK(cp);
  auto old_files=internal::ReadManifest(root,cp.value().generation);
  CHECK(old_files&&old_files.value().size()==5);
  auto planned_tasks=internal::PlanCompactions(root,old_files.value(),0,config);
  std::uint64_t expected_read_bytes=0;
  for(const auto& task:planned_tasks)if(!task.full_expire)
    for(const auto& input:task.inputs)expected_read_bytes+=fs::file_size(root/input.relative_path);
  auto before_metrics=db.value()->GetMetrics();
  CHECK(before_metrics.flush_segment_bytes_written>0);
  CHECK(before_metrics.compaction_bytes_read==0&&before_metrics.compaction_bytes_written==0);
  CHECK(db.value()->Compact());
  auto after=db.value()->Scan({1,2},0,20);CHECK(after);
  auto points=Drain(after.value());CHECK(points.size()==model.size());
  for(std::size_t i=0;i<model.size();++i)CHECK(points[i].series_id==model[i].series_id&&
      points[i].timestamp==model[i].timestamp&&points[i].value==model[i].value);
  auto cp2=internal::ReadCheckpoint(root,8);CHECK(cp2&&cp2.value().generation>cp.value().generation);
  auto new_files=internal::ReadManifest(root,cp2.value().generation);
  CHECK(new_files&&new_files.value().size()==3);
  std::uint64_t expected_written_bytes=0;
  for(const auto& file:new_files.value())if(file.generation==cp2.value().generation)
    expected_written_bytes+=fs::file_size(root/file.relative_path);
  auto after_metrics=db.value()->GetMetrics();
  CHECK(after_metrics.compaction_bytes_read==expected_read_bytes);
  CHECK(after_metrics.compaction_bytes_written==expected_written_bytes);
  CHECK(after_metrics.flush_segment_bytes_written==before_metrics.flush_segment_bytes_written);
  CHECK(db.value()->Compact());
  auto no_op_metrics=db.value()->GetMetrics();
  CHECK(no_op_metrics.compaction_bytes_read==after_metrics.compaction_bytes_read);
  CHECK(no_op_metrics.compaction_bytes_written==after_metrics.compaction_bytes_written);
  CHECK(CountFiles(root)>new_files.value().size());
  auto old_points=Drain(old.value());CHECK(old_points.size()==model.size());
  old.value()->Close();before.value()->Close();after.value()->Close();
  for(int i=0;i<100&&CountFiles(root)>new_files.value().size();++i)
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  CHECK(CountFiles(root)==new_files.value().size());
  db.value().reset();
  auto reopened=Engine::Open(root,config);CHECK(reopened);
  auto scan=reopened.value()->Scan({1,2},0,20);CHECK(scan&&Drain(scan.value()).size()==model.size());
  reopened.value().reset();fs::remove_all(root);
  std::cout<<"phase07_compaction passed\n";
}
