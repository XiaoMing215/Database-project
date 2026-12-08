#include "workloads.h"
#include <algorithm>
#include <stdexcept>

namespace tsdb::bench {
Workload::Workload(std::uint64_t seed,std::size_t series_count,std::size_t writers,
    std::size_t writer,Distribution distribution)
    :rng_(seed+writer*UINT64_C(0x9e3779b97f4a7c15)),writers_(writers),writer_(writer),
     distribution_(distribution) {
  if(writers==0||writer>=writers||series_count<=writer)
    throw std::invalid_argument("invalid workload writer partition");
  counts_.resize((series_count+writers-1-writer)/writers,0);
}
SeriesId Workload::SeriesAt(std::size_t local) const noexcept {
  return static_cast<SeriesId>(writer_+1+local*writers_);
}
void Workload::RestoreCounts(std::vector<std::uint64_t> counts){
  if(counts.size()!=counts_.size())throw std::invalid_argument("wrong series counts");
  counts_=std::move(counts);
}
std::vector<DataPoint> Workload::Next(std::size_t count){
  std::vector<DataPoint> points;points.reserve(count);
  const auto size=counts_.size();
  const auto hot_size=distribution_==Distribution::HotOne?1:
      distribution_==Distribution::HotOnePercent?std::max<std::size_t>(1,size/100):
      distribution_==Distribution::HotTenPercent?std::max<std::size_t>(1,size/10):size;
  for(std::size_t i=0;i<count;++i){
    const bool hot=distribution_!=Distribution::Uniform&&rng_()%10<8;
    auto local=static_cast<std::size_t>(rng_()%(hot?hot_size:size));
    auto timestamp=++counts_[local];
    points.push_back({SeriesAt(local),static_cast<std::int64_t>(timestamp),
                      static_cast<double>(timestamp)});
  }
  return points;
}
std::vector<DataPoint> Workload::Invalid(std::size_t count,std::size_t position,
                                        InvalidKind kind,std::int64_t cutoff){
  if(count==0||position>=count)throw std::invalid_argument("invalid injection position");
  auto previous=counts_;
  auto points=Next(count);
  counts_=std::move(previous); // A rejected batch must not advance generator state.
  if(kind==InvalidKind::BelowCutoff){points[position].timestamp=cutoff-1;return points;}
  auto found=std::find_if(counts_.begin(),counts_.end(),[](auto value){return value>0;});
  if(found==counts_.end())throw std::invalid_argument("invalid injection requires warmup");
  auto local=static_cast<std::size_t>(found-counts_.begin());
  auto target=SeriesAt(local);
  std::int64_t base=static_cast<std::int64_t>(*found);
  for(std::size_t i=0;i<position;++i)if(points[i].series_id==target)base=points[i].timestamp;
  points[position].series_id=target;
  points[position].timestamp=kind==InvalidKind::Reverse?base-1:base;
  return points;
}
} // namespace tsdb::bench
