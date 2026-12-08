#include "compaction.h"
#include <cstdlib>
#include <limits>
#include <map>
#include <string_view>
#include <unistd.h>

namespace tsdb::internal {
namespace {
void CrashAt(const char* event){const char* requested=std::getenv("TSDB_CRASH_AT");
  if(requested&&std::string_view(requested)==event)::_exit(77);}
}
std::vector<CompactionTask> PlanCompactions(const std::vector<SegmentInfo>& segments,
                                            std::int64_t cutoff,Config config){
  std::map<std::pair<std::uint32_t,std::int64_t>,std::vector<SegmentInfo>> groups;
  for(const auto& segment:segments)groups[{segment.shard,segment.window}].push_back(segment);
  std::vector<CompactionTask> tasks;
  auto cutoff_window=WindowId(cutoff,config.window_ms);
  for(auto& [key,group]:groups){
    bool fully_expired=key.second<cutoff_window;
    bool partial=key.second==cutoff_window&&cutoff%config.window_ms!=0;
    if(group.size()>1||fully_expired||partial)
      tasks.push_back({key.first,key.second,std::move(group),cutoff,fully_expired});
  }
  return tasks;
}
Result<std::optional<SegmentInfo>> RunCompaction(const std::filesystem::path& root,
    Config config,const CompactionTask& task,CommitVersion generation){
  if(task.inputs.empty()||task.shard>=config.shard_count)
    return Result<std::optional<SegmentInfo>>::Failure(ErrorCode::InvalidArgument,"invalid compaction task");
  for(const auto& info:task.inputs)if(info.shard!=task.shard||info.window!=task.window)
    return Result<std::optional<SegmentInfo>>::Failure(ErrorCode::InvalidArgument,"cross-window compaction");
  std::vector<DataPoint> points;
  for(const auto& info:task.inputs){
    if(task.full_expire)continue;
    auto read=ReadSegment(root,info);
    if(!read)return Result<std::optional<SegmentInfo>>::Failure(read.error().code,read.error().message);
    for(const auto& point:read.value())if(point.timestamp>=task.cutoff)points.push_back(point);
  }
  CrashAt("before_compaction_output");
  if(points.empty())return Result<std::optional<SegmentInfo>>::Success(std::nullopt);
  auto written=WriteSegment(root,config,task.shard,task.window,generation,std::move(points));
  if(!written)return Result<std::optional<SegmentInfo>>::Failure(written.error().code,written.error().message);
  CrashAt("after_compaction_output");
  return Result<std::optional<SegmentInfo>>::Success(written.value());
}
} // namespace tsdb::internal
