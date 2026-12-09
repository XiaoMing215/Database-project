#include "compaction.h"
#include <algorithm>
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
std::vector<CompactionTask> PlanCompactions(const std::filesystem::path& root,
                                            const std::vector<SegmentInfo>& segments,
                                            std::int64_t cutoff,Config config){
  std::map<std::pair<std::uint32_t,std::int64_t>,std::vector<SegmentInfo>> groups;
  for(const auto& segment:segments)groups[{segment.shard,segment.window}].push_back(segment);
  std::vector<CompactionTask> tasks;
  auto cutoff_window=WindowId(cutoff,config.window_ms);
  for(auto& [key,group]:groups){
    bool fully_expired=key.second<cutoff_window;
    bool partial=key.second==cutoff_window&&cutoff%config.window_ms!=0;
    if(fully_expired){
      tasks.push_back({key.first,key.second,std::move(group),cutoff,true});
      continue;
    }
    // A partial window must rewrite its whole span to filter expired points.
    if(partial){
      tasks.push_back({key.first,key.second,std::move(group),cutoff,false});
      continue;
    }
    if(group.size()<=1)continue;
    // Size-bounded fan-in: merge only the smallest segments whose total stays
    // under the input byte cap, so one compaction never materializes the whole
    // (potentially very large) hot window in memory. Larger segments wait for
    // peers of similar size, matching size-tiered compaction.
    std::vector<std::pair<std::uint64_t,const SegmentInfo*>> sized;
    sized.reserve(group.size());
    for(const auto& info:group){
      std::error_code ec;
      auto size=std::filesystem::file_size(root/info.relative_path,ec);
      if(ec)size=0;
      sized.push_back({static_cast<std::uint64_t>(size),&info});
    }
    std::sort(sized.begin(),sized.end(),
              [](const auto& a,const auto& b){return a.first<b.first;});
    std::vector<SegmentInfo> inputs;
    std::uint64_t bytes=0;
    for(const auto& [size,info]:sized){
      if(!inputs.empty()&&bytes+size>config.compaction_max_input_bytes)break;
      inputs.push_back(*info);
      bytes+=size;
      if(bytes>=config.compaction_max_input_bytes)break;
    }
    if(inputs.size()>1)
      tasks.push_back({key.first,key.second,std::move(inputs),cutoff,false});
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
    // Append directly via ScanSegment to avoid materializing each input segment
    // twice (ReadSegment returns a full vector, then a copy into `points`).
    auto scanned=ScanSegment(root,info,[&](const DataPoint& point){
      if(point.timestamp>=task.cutoff)points.push_back(point);
      return true;
    });
    if(!scanned)return Result<std::optional<SegmentInfo>>::Failure(
        scanned.error().code,scanned.error().message);
  }
  CrashAt("before_compaction_output");
  if(points.empty())return Result<std::optional<SegmentInfo>>::Success(std::nullopt);
  auto written=WriteSegment(root,config,task.shard,task.window,generation,std::move(points));
  if(!written)return Result<std::optional<SegmentInfo>>::Failure(written.error().code,written.error().message);
  CrashAt("after_compaction_output");
  return Result<std::optional<SegmentInfo>>::Success(written.value());
}
} // namespace tsdb::internal
