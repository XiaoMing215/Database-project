#pragma once
#include <tsdb/engine.h>
#include <algorithm>
#include <array>
#include <chrono>
#include <cmath>
#include <iostream>
#include <set>
#include <vector>

namespace tsdb::scatter {
using Clock=std::chrono::steady_clock;

// Four producer lanes, 25 strata per lane, one target among each 100 IDs.
// Swap slot zero with the target to keep the background IDs disjoint.
constexpr SeriesId Id(std::size_t lane, std::size_t group, std::size_t slot) {
  const auto target=(37*group+17*lane+11)%100;
  const auto local=slot==0 ? target : slot==target ? 0 : slot;
  return 1+lane+4*(group*100+local);
}

inline std::set<SeriesId> Targets() {
  std::set<SeriesId> ids;
  for(std::size_t lane=0;lane<4;++lane)
    for(std::size_t g=0;g<25;++g) ids.insert(Id(lane,g,0));
  return ids;
}

// Every stride-th record is a target. 40M uses 4, 100M uses 10.
constexpr DataPoint Point(std::size_t lane, std::uint64_t seq, std::size_t stride) {
  const bool hit=seq%stride==0;
  const auto pos=hit ? seq/stride : seq-seq/stride-1;
  const auto width=hit ? 25u : 2475u;
  const auto slot=hit ? 0 : 1+pos%99;
  const auto group=hit ? pos%25 : (pos%width)/99;
  const auto time=static_cast<std::int64_t>(pos/width+1);
  return {Id(lane,group,slot),time,static_cast<double>(time)};
}
static_assert(Point(0,9999996,4).timestamp==100000);
static_assert(Point(3,24999990,10).timestamp==100000);
static_assert(Point(0,1,4).series_id!=Point(0,0,4).series_id);

inline Result<std::uint64_t> QueryRange(Engine& db, const std::set<SeriesId>& ids,
                                 std::int64_t start, std::int64_t end, std::size_t width) {
  const std::vector<SeriesId> ordered(ids.begin(),ids.end());
  auto cursor = db.Scan(ids, start, end);
  if (!cursor) {
    return Result<std::uint64_t>::Failure(cursor.error().code,
                                          cursor.error().message);
  }
  std::uint64_t count = 0;
  for (;;) {
    auto next = cursor.value()->Next();
    if (!next) {
      return Result<std::uint64_t>::Failure(next.error().code,
                                            next.error().message);
    }
    if (!next.value()) break;
    const auto& point = *next.value();
    if (point.timestamp < start || point.timestamp >= end ||

        point.timestamp != start + static_cast<std::int64_t>(count / ids.size()) ||
        point.series_id != ordered[count % ids.size()] ||
        point.value != static_cast<double>(point.timestamp)) {
      return Result<std::uint64_t>::Failure(ErrorCode::CorruptMetadata,
                                            "query returned an invalid point");
    }
    ++count;
  }
  cursor.value()->Close();
  if (count != width * ids.size())
    return Result<std::uint64_t>::Failure(ErrorCode::CorruptMetadata, "missing query points");
  return Result<std::uint64_t>::Success(count);
}


inline double Milliseconds(Clock::time_point start) {
  return std::chrono::duration<double,std::milli>(Clock::now()-start).count();
}

inline void PrintSamples(const std::vector<double>& values) {
  std::cout << '[';
  for (std::size_t i=0; i<values.size(); ++i) {
    if (i) std::cout << ',';
    std::cout << values[i];
  }
  std::cout << ']';
}

// One 1000-tick bucket per ID per interval. Value equals timestamp, so
// expected results follow directly from the arithmetic series.
inline bool CheckAggregate(Engine& db, const std::set<SeriesId>& ids, AggregateOperation op, std::int64_t first) {
  constexpr std::int64_t step=1000;
  auto cursor=db.Aggregate(ids,first,first+100000,step,op);
  if (!cursor) return false;
  std::array<int,10001> ranks{};
  int rank=0;
  for(auto id:ids) ranks.at(id)=++rank;
  std::array<bool,10000> seen{};
  for (;;) {
    auto item=cursor.value()->Next();
    if (!item) return false;
    if (!item.value()) break;
    const auto& v=*item.value();
    const auto a=v.bucket_start;
    if (a<first || a>=first+100000 || (a-first)%step || v.bucket_end!=a+step ||
        v.series_id>=ranks.size() || !ranks[v.series_id]) return false;
    const auto index=((a-first)/step)*100+ranks[v.series_id]-1;
    if (seen[index]) return false;
    seen[index]=true;
    const double avg=a+(step-1)*0.5;
    if (op==AggregateOperation::Count) {
      const auto* count=std::get_if<std::uint64_t>(&v.result);
      if (!count || *count!=step) return false;
    } else {
      const auto* x=std::get_if<double>(&v.result);
      const double expected=op==AggregateOperation::Sum ? avg*step :
          op==AggregateOperation::Min ? a : op==AggregateOperation::Max ? a+step-1 : avg;
      if (!x || *x!=expected) return false;
    }
  }
  cursor.value()->Close();
  return std::all_of(seen.begin(),seen.end(),[](bool x){return x;});
}

struct Measurement {
  std::set<SeriesId> ids;
  std::int64_t first, end;
  std::size_t width, repeats;
  bool detailed;
  double warm=0, wall=0;
  std::vector<double> samples;
  std::array<std::vector<double>,5> agg;
  std::array<double,5> agg_warm{},agg_wall{};
  Measurement(std::int64_t from, std::size_t points=100000, std::size_t times=3,
              bool extensive=true, std::size_t count=100)
      :first(from),end(from+points),width(points),repeats(times),detailed(extensive) {
    if(detailed) ids=Targets();
    else for(SeriesId id=1;id<=count;++id) ids.insert(id);
  }

  bool Verify(Engine& db) const {
    return bool(QueryRange(db,ids,first,end,width));
  }
  bool Run(Engine& db) {
    if(detailed){
      auto t=Clock::now();
      if(!Verify(db)){std::cerr<<"first scan failed\n";return false;}
      warm=Milliseconds(t);
    }
    auto start=Clock::now();
    for(std::size_t i=0;i<repeats;++i) {
      auto t=Clock::now();
      if(!Verify(db)){std::cerr<<"timed scan failed\n";return false;}
      samples.push_back(Milliseconds(t));
    }
    wall=Milliseconds(start);
    if(!detailed)return true;
    const std::array<AggregateOperation,5> ops{AggregateOperation::Count,AggregateOperation::Sum,
        AggregateOperation::Min,AggregateOperation::Max,AggregateOperation::Avg};
    for(std::size_t i=0;i<ops.size();++i){
      auto t=Clock::now();
      if(!CheckAggregate(db,ids,ops[i],first)){
        std::cerr<<"aggregate warmup failed at "<<i<<'\n';return false;
      }
      agg_warm[i]=Milliseconds(t);
      start=Clock::now();
      for(std::size_t j=0;j<repeats;++j){
        t=Clock::now();
        if(!CheckAggregate(db,ids,ops[i],first)){
          std::cerr<<"aggregate failed at "<<i<<'\n';return false;
        }
        agg[i].push_back(Milliseconds(t));
      }
      agg_wall[i]=Milliseconds(start);
    }
    return true;
  }
  static double P(std::vector<double> v,double p){
    std::sort(v.begin(),v.end());
    return v.at(static_cast<std::size_t>(std::ceil(p*v.size()))-1);
  }
  void Print() const {
    std::cout<<"\"wide_scan\":"<<(detailed?"true":"false")
             <<",\"query_start\":"<<first<<",\"query_end\":"<<end
             <<",\"query_ids\":"<<ids.size()<<",\"points_per_id\":"<<width
             <<",\"query_points\":"<<ids.size()*width<<",\"query_repeats\":"<<samples.size()
             <<",\"query_p50_ms\":"<<P(samples,.5)<<",\"query_p95_ms\":"<<P(samples,.95)
             <<",\"query_p99_ms\":"<<P(samples,.99)<<",\"scan_warmup_ms\":"<<warm
             <<",\"scan_wall_ms\":"<<wall<<",\"target_ids\":[";
    bool comma=false;
    std::array<int,8> shards{};
    for(auto id:ids){
      if(comma)std::cout<<',';
      comma=true;
      std::cout<<id;
      ++shards.at(ShardForSeries(id,Config{}));
    }
    std::cout<<"],\"target_shard_counts\":[";
    for(std::size_t i=0;i<8;++i)std::cout<<(i?",":"")<<shards[i];
    std::cout<<"],\"scan_samples_ms\":";
    PrintSamples(samples);
    std::cout<<",\"aggregates\":{";
    const char* names[]={"COUNT","SUM","MIN","MAX","AVG"};
    if(detailed)for(std::size_t i=0;i<agg.size();++i){
      if(i)std::cout<<',';
      std::cout<<'"'<<names[i]<<"\":{\"buckets\":10000,\"window_ms\":1000"
               <<",\"warmup_ms\":"<<agg_warm[i]<<",\"wall_ms\":"<<agg_wall[i]
               <<",\"p50_ms\":"<<P(agg[i],.5)<<",\"samples_ms\":";
      PrintSamples(agg[i]);
      std::cout<<'}';
    }
    std::cout<<'}';
  }
};
} // namespace tsdb::scatter
