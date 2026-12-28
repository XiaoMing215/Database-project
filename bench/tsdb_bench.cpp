#include "workloads.h"
#include "scatter.h"
#include "query.h"
#include "segment_index.h"
#include <tsdb/config.h>
#include "verify_ranges.h"
#include <tsdb/engine.h>
#include <algorithm>
#include <atomic>
#include <charconv>
#include <chrono>
#include <filesystem>
#include <iomanip>
#include <iostream>
#include <limits>
#include <mutex>
#include <numeric>
#include <set>
#include <string>
#include <sys/resource.h>
#include <sys/wait.h>
#include <sys/utsname.h>
#include <thread>
#include <unistd.h>
#include <vector>

namespace fs=std::filesystem;
using namespace tsdb;
using namespace tsdb::bench;
using Clock=std::chrono::steady_clock;
struct Options {
  fs::path root;
  std::string mode="write",distribution="uniform";
  std::uint64_t seed=42;
  std::size_t writers=1,readers=0,series=10000,batch=100,batches=10,queries=10;
  std::size_t query_series=1,warmup=2,repeats=3,flush_every_batches=0;
  std::size_t query_concurrency=16;
  std::int64_t window_ms=3'600'000;
  std::int64_t query_end=INT64_MAX;
  std::size_t duration_seconds=0;
  std::size_t expire_interval_seconds=0;
  std::uint64_t initial_records=800'000'000,append_records=400'000'000;
  std::size_t course_query_ids=100,course_points_per_id=100000;
  std::size_t course_processes=4,course_run_seconds=7200;
  bool course_plan=false;
  bool existing=false,scatter_import=false;
};
struct Samples {std::vector<double> write_ms,read_ms,query_open_ms,query_consume_ms,next_ms;
  std::uint64_t points=0,queries=0,returned=0;
  Clock::time_point read_begin{},read_end{},write_begin{},write_end{};};
static double Seconds(Clock::time_point a,Clock::time_point b){return std::chrono::duration<double>(b-a).count();}
static double Percentile(std::vector<double> samples,double p){
  if(samples.empty())return 0;
  std::sort(samples.begin(),samples.end());
  auto index=static_cast<std::size_t>((samples.size()-1)*p);
  return samples[index];
}
static bool ParseUnsigned(const std::string& s,std::uint64_t& v){
  auto result=std::from_chars(s.data(),s.data()+s.size(),v);
  return result.ec==std::errc{}&&result.ptr==s.data()+s.size();
}
static std::string Json(const std::string& s){
  std::string out="\"";for(char c:s){if(c=='\"'||c=='\\')out+='\\';
    if(c=='\n'){out+="\\n";continue;}out+=c;}return out+'\"';
}
static void Usage(){std::cout<<
  "tsdb_bench --root DIR [--mode write|query|mixed|invalid|flush|recovery] "
  "[--distribution uniform|hot1|hot1pct|hot10pct] [--seed N] [--writers N] "
  "[--readers N] [--series N] [--batch N] [--batches N] [--queries N] "
  "[--query-series N] [--query-end N] [--warmup N] [--repeats N] "
  "[--query-concurrency N] "
  "[--window-ms N] [--duration-seconds N] [--flush-every-batches N] "
  "[--expire-interval-seconds N] [--existing] [--scatter-import] [--course-plan]\n"
  "Course plan fields: --initial-records N --append-records N "
  "[--course-query-ids N] [--course-points-per-id N] "
  "[--course-processes N] [--course-run-seconds N].\n"
  "Each repetition creates a fresh rep-N directory and prints one JSON line. "
  "All writes use synchronous durability; timed write runs include final Flush and Compact.\n";
}
static bool Parse(int argc,char** argv,Options& o){
  for(int i=1;i<argc;++i){std::string key=argv[i];if(key=="--help"){Usage();std::exit(0);}
    if(key=="--scatter-import"){o.scatter_import=true;continue;}
    if(key=="--existing"){o.existing=true;continue;}
    if(key=="--course-plan"){o.course_plan=true;continue;}
    if(i+1==argc)return false;
    std::string value=argv[++i];std::uint64_t number=0;
    if(key=="--root"){o.root=value;continue;}
    if(key=="--mode"){o.mode=value;continue;}
    if(key=="--distribution"){o.distribution=value;continue;}
    if(!ParseUnsigned(value,number))return false;
    if(key=="--seed")o.seed=number;
    else if(key=="--writers")o.writers=number;
    else if(key=="--readers")o.readers=number;
    else if(key=="--series")o.series=number;
    else if(key=="--batch")o.batch=number;
    else if(key=="--batches")o.batches=number;
    else if(key=="--queries")o.queries=number;
    else if(key=="--query-series")o.query_series=number;
    else if(key=="--query-concurrency")o.query_concurrency=number;
    else if(key=="--warmup")o.warmup=number;
    else if(key=="--repeats")o.repeats=number;
    else if(key=="--window-ms"&&number<=INT64_MAX)o.window_ms=static_cast<std::int64_t>(number);
    else if(key=="--query-end"&&number<=INT64_MAX)o.query_end=static_cast<std::int64_t>(number);
    else if(key=="--duration-seconds")o.duration_seconds=number;
    else if(key=="--flush-every-batches")o.flush_every_batches=number;
    else if(key=="--expire-interval-seconds")o.expire_interval_seconds=number;
    else if(key=="--initial-records")o.initial_records=number;
    else if(key=="--append-records")o.append_records=number;
    else if(key=="--course-query-ids")o.course_query_ids=number;
    else if(key=="--course-points-per-id")o.course_points_per_id=number;
    else if(key=="--course-processes")o.course_processes=number;
    else if(key=="--course-run-seconds")o.course_run_seconds=number;
    else return false;
  }
  const bool course_fields_valid =
    o.course_processes==4 && o.course_run_seconds==7200 &&
    o.initial_records==800'000'000 && o.append_records==400'000'000 &&
    o.course_query_ids==100 && o.course_points_per_id==100'000;
  if(o.scatter_import && (o.mode!="write" || o.writers!=4 || o.series!=10000 ||
      o.batches!=5000 || o.batch!=5000 || o.warmup!=0 || o.duration_seconds ||
      o.existing || o.course_plan || o.distribution!="uniform"))return false;
  if (o.course_plan) return !o.root.empty() && course_fields_valid;
  return !o.root.empty()&&o.writers>0&&o.writers<=4&&o.series>=o.writers&&
    o.series<=100000&&o.readers<=16&&o.batch>0&&o.batch<=5000&&o.batches>0&&
    o.queries>0&&o.query_series>0&&o.query_series<=o.series&&o.repeats>0&&
    o.query_concurrency>0&&o.query_concurrency<=1024&&
    o.window_ms>0&&o.query_end>0&&o.duration_seconds<=3600&&
    (o.mode=="write"||o.mode=="query"||o.mode=="mixed"||o.mode=="invalid"||
     o.mode=="flush"||o.mode=="recovery")&&
    (o.distribution=="uniform"||o.distribution=="hot1"||
     o.distribution=="hot1pct"||o.distribution=="hot10pct")&&
    (o.mode!="mixed"||o.readers>0)&&(o.mode!="query"||o.readers>0)&&
    (o.duration_seconds==0||o.mode=="mixed"||o.mode=="write")&&
    (o.expire_interval_seconds==0||
      (o.mode=="mixed"&&o.duration_seconds>o.expire_interval_seconds))&&
    (!o.existing||o.repeats==1);
}
static int PrintCoursePlan(const Options& o) {
  const std::uint64_t total=o.initial_records+o.append_records;
  std::cout << "{\"benchmark\":\"course-1203\",\"execution\":\"plan-only\""
    << ",\"initial_records\":" << o.initial_records
    << ",\"append_records\":" << o.append_records
    << ",\"total_records\":" << total
    << ",\"run_seconds\":" << o.course_run_seconds
    << ",\"writer_processes\":" << o.course_processes
    << ",\"query_ids\":" << o.course_query_ids
    << ",\"points_per_id\":" << o.course_points_per_id
    << ",\"root\":" << Json(o.root.string())
    << ",\"same_directory_multiprocess_supported\":false"
    << ",\"large_run_started\":false"
    << ",\"reason\":\"current Engine/WAL/CommitLog are single-process; four processes must not share one database directory before a cross-process commit protocol exists\""
    << ",\"required_measurements\":[\"initial_import_seconds\",\"average_records_per_second\",\"peak_records_per_second\",\"query_latency_p50_p95_p99_ms\",\"query_throughput\",\"perf_profile\"]"
    << "}\n";
  return 0;
}
static Distribution Dist(const std::string& value){
  if(value=="hot1")return Distribution::HotOne;
  if(value=="hot1pct")return Distribution::HotOnePercent;
  if(value=="hot10pct")return Distribution::HotTenPercent;
  return Distribution::Uniform;
}
static std::uint64_t Filesize(const fs::path& root,const std::string& extension){
  std::uint64_t size=0;std::error_code ec;
  for(fs::recursive_directory_iterator it(root,ec),end;!ec&&it!=end;it.increment(ec)){
    if(!it->is_regular_file(ec))continue;
    if(extension.empty()||it->path().extension()==extension)size+=it->file_size(ec);
  }
  return size;
}
static std::uint64_t FileCount(const fs::path& root,const std::string& extension){
  std::uint64_t count=0;std::error_code ec;
  for(fs::recursive_directory_iterator it(root,ec),end;!ec&&it!=end;it.increment(ec))
    if(it->is_regular_file(ec)&&(extension.empty()||it->path().extension()==extension))++count;
  return count;
}
static std::uint64_t OpenFileCount(){
  std::uint64_t count=0;std::error_code ec;
  for(fs::directory_iterator it("/proc/self/fd",ec),end;!ec&&it!=end;it.increment(ec))++count;
  return count;
}
static std::uint64_t WalBytes(const fs::path& root){
  std::uint64_t size=0;std::error_code ec;
  for(fs::recursive_directory_iterator it(root,ec),end;!ec&&it!=end;it.increment(ec)){
    if(!it->is_regular_file(ec))continue;
    auto name=it->path().filename().string();
    if(name.rfind("wal-",0)==0||name.rfind("commit-",0)==0)size+=it->file_size(ec);
  }
  return size;
}
static std::size_t ExpectedVisible(const std::vector<Workload>& workloads,std::int64_t cutoff){
  std::size_t total=0;
  for(const auto& generator:workloads)for(auto count:generator.Counts())
    if(count>=static_cast<std::uint64_t>(cutoff))total+=count-static_cast<std::uint64_t>(cutoff)+1;
  return total;
}
static bool Verify(Engine& db,const std::vector<Workload>& workloads,std::int64_t cutoff){
  std::set<SeriesId> ids;
  auto total=ExpectedVisible(workloads,cutoff);
  for(const auto& generator:workloads){
    for(std::size_t local=0;local<generator.LocalSeries();++local){
      ids.insert(generator.SeriesAt(local));
    }
  }
  std::size_t seen=0;std::int64_t previous_time=std::numeric_limits<std::int64_t>::min();
  SeriesId previous_id=0;
  bool ok=CheckAll(db,ids,[&](const DataPoint& point){
    if(point.timestamp<previous_time||
        (point.timestamp==previous_time&&point.series_id<=previous_id)||point.value!=point.timestamp)return false;
    previous_time=point.timestamp;previous_id=point.series_id;++seen;
    return true;
  });
  if(!ok)return false;
  return seen==total;
}
static int Run(const Options& o,std::size_t repetition){
  const auto run_begin=Clock::now();
  auto path=o.existing?o.root:o.root/("rep-"+std::to_string(repetition));
  if(!o.existing&&fs::exists(path)){std::cerr<<"refusing existing database: "<<path<<'\n';return 2;}
  if(o.existing&&!fs::exists(path/"META")){std::cerr<<"existing database missing\n";return 2;}
  Config config{8,o.window_ms};config.query_concurrency_limit=o.query_concurrency;
  auto open_begin=Clock::now();auto opened=Engine::Open(path,config);
  if(!opened){std::cerr<<"open failed: "<<opened.error().message<<'\n';return 2;}
  auto open_seconds=Seconds(open_begin,Clock::now());
  auto db=std::move(opened.value());
  std::vector<Workload> generators;generators.reserve(o.writers);
  for(std::size_t writer=0;writer<o.writers;++writer)
    generators.emplace_back(o.seed+repetition,o.series,o.writers,writer,Dist(o.distribution));
  if(o.existing){
    std::vector<std::vector<std::uint64_t>> counts;
    for(const auto& generator:generators)counts.emplace_back(generator.LocalSeries(),0);
    std::set<SeriesId> ids;for(SeriesId id=1;id<=o.series;++id)ids.insert(id);
    if(!CheckAll(*db,ids,[&](const DataPoint& point){
      auto writer=(point.series_id-1)%o.writers;
      auto local=(point.series_id-1)/o.writers;
      if(point.series_id==0||point.series_id>o.series||point.timestamp<0||
          local>=counts[writer].size()){std::cerr<<"existing series outside workload\n";return false;}
      counts[writer][local]=std::max(counts[writer][local],static_cast<std::uint64_t>(point.timestamp));
      return true;
    }))return 2;
    for(std::size_t writer=0;writer<o.writers;++writer)generators[writer].RestoreCounts(std::move(counts[writer]));
  }
  auto warmup_begin=Clock::now();
  for(std::size_t warm=0;warm<o.warmup;++warm)for(auto& generator:generators){
    auto points=generator.Next(o.batch);auto result=db->WriteBatch(points);
    if(!result){std::cerr<<"warmup failed: "<<result.error().message<<'\n';return 2;}
  }
  auto warmup_seconds=Seconds(warmup_begin,Clock::now());
  Samples samples;std::mutex samples_mutex,error_mutex;std::string error;
  std::atomic<bool> go{false};std::atomic<std::size_t> writers_finished{0},completed_batches{0};
  std::atomic<std::int64_t> cutoff{1};std::atomic<std::size_t> expiration_count{0};
  std::atomic<std::size_t> maintenance_flushes{0},maintenance_compactions{0};
  auto deadline=Clock::time_point::max();
  auto write_worker=[&](std::size_t writer){
    auto& generator=generators[writer];Samples local;
    std::vector<std::uint64_t> counts;
    if(o.scatter_import)counts.resize(generator.LocalSeries());
    while(!go.load(std::memory_order_acquire))std::this_thread::yield();
    for(std::size_t batch=0;o.duration_seconds?Clock::now()<deadline:batch<o.batches;++batch){
      std::vector<DataPoint> points;
      if(o.scatter_import){
        points.reserve(o.batch);
        for(std::size_t i=0;i<o.batch;++i){
          auto p=scatter::Point(writer,batch*o.batch+i,10);
          ++counts[(p.series_id-1)/4];
          points.push_back(p);
        }
      }else points=generator.Next(o.batch);
      auto begin=Clock::now();auto result=db->WriteBatch(points);
      auto end=Clock::now();
      if(!result){std::lock_guard lock(error_mutex);error=result.error().message;break;}
      if(local.write_ms.empty()) local.write_begin=begin;
      local.write_end=end;
      local.write_ms.push_back(Seconds(begin,end)*1000);local.points+=points.size();
      auto completed=++completed_batches;
      if(o.mode=="flush"){
        auto flushed=db->Flush();
        if(!flushed){std::lock_guard lock(error_mutex);error=flushed.error().message;break;}
        ++maintenance_flushes;
      }else if(o.flush_every_batches&&completed%o.flush_every_batches==0){
        auto flushed=db->Flush();
        if(!flushed){std::lock_guard lock(error_mutex);error=flushed.error().message;break;}
        ++maintenance_flushes;
      }
    }
    if(o.scatter_import)generator.RestoreCounts(std::move(counts));
    ++writers_finished;
    std::lock_guard lock(samples_mutex);samples.points+=local.points;
    if(!local.write_ms.empty()){
      if(samples.write_ms.empty()||local.write_begin<samples.write_begin)
        samples.write_begin=local.write_begin;
      samples.write_end=std::max(samples.write_end,local.write_end);
    }
    samples.write_ms.insert(samples.write_ms.end(),local.write_ms.begin(),local.write_ms.end());
  };
  auto read_worker=[&](std::size_t reader){Samples local;
    std::set<SeriesId> ids;for(std::size_t i=0;i<o.query_series;++i)
      ids.insert(static_cast<SeriesId>((reader*o.query_series+i)%o.series+1));
    while(!go.load(std::memory_order_acquire))std::this_thread::yield();
    for(std::size_t query=0;o.duration_seconds?Clock::now()<deadline:query<o.queries;++query){
      auto begin=Clock::now();auto result=db->Scan(ids,0,o.query_end);
      auto opened_at=Clock::now();
      if(!result){std::lock_guard lock(error_mutex);error=result.error().message;break;}
      std::int64_t previous=std::numeric_limits<std::int64_t>::min();
      std::uint64_t next_seen=0;
      for(;;){auto next_begin=Clock::now();auto next=result.value()->Next();
        auto next_end=Clock::now();if(!next){
          std::lock_guard lock(error_mutex);error=next.error().message;break;}
        if(!next.value())break;
        if(next_seen++%64==0)local.next_ms.push_back(Seconds(next_begin,next_end)*1000);
        if(next.value()->timestamp<previous){std::lock_guard lock(error_mutex);error="query sort order";break;}
        previous=next.value()->timestamp;
      }
      auto consumed_at=Clock::now();result.value()->Close();
      if(!local.queries)local.read_begin=begin;
      local.read_end=consumed_at;
      local.returned+=next_seen;
      local.query_open_ms.push_back(Seconds(begin,opened_at)*1000);
      local.query_consume_ms.push_back(Seconds(opened_at,consumed_at)*1000);
      local.read_ms.push_back(Seconds(begin,consumed_at)*1000);++local.queries;
    }
    std::lock_guard lock(samples_mutex);
    if(local.queries){
      if(!samples.queries||local.read_begin<samples.read_begin)
        samples.read_begin=local.read_begin;
      samples.read_end=std::max(samples.read_end,local.read_end);
    }
    samples.returned+=local.returned;
    samples.queries+=local.queries;
    samples.read_ms.insert(samples.read_ms.end(),local.read_ms.begin(),local.read_ms.end());
    samples.query_open_ms.insert(samples.query_open_ms.end(),local.query_open_ms.begin(),local.query_open_ms.end());
    samples.query_consume_ms.insert(samples.query_consume_ms.end(),local.query_consume_ms.begin(),local.query_consume_ms.end());
    samples.next_ms.insert(samples.next_ms.end(),local.next_ms.begin(),local.next_ms.end());
  };
  struct rusage before{},after{};getrusage(RUSAGE_SELF,&before);
  auto start=Clock::now();std::vector<std::thread> workers;
  double preload_seconds=0;
  auto blocks_before=internal::ReadBlocks(),stats_before=internal::BlockStatsHits();
  if(o.duration_seconds)deadline=start+std::chrono::seconds(o.duration_seconds);
  if(o.mode=="query"){
    auto preload_begin=Clock::now();
    for(std::size_t batch=0;batch<o.batches;++batch)for(auto& generator:generators){
      auto points=generator.Next(o.batch);auto written=db->WriteBatch(points);
      if(!written){std::cerr<<"query preload failed: "<<written.error().message<<'\n';return 2;}
    }
    if(!db->Flush()||!db->Compact())return 2;
    preload_seconds=Seconds(preload_begin,Clock::now());
    start=Clock::now();
    getrusage(RUSAGE_SELF,&before);
    blocks_before=internal::ReadBlocks();stats_before=internal::BlockStatsHits();
  }
  auto stage_metrics_before=db->GetMetrics();
  if(o.mode=="invalid"){
    auto expired=db->ExpireBefore(1);if(!expired)return 2;
    auto& generator=generators[0];
    for(auto kind:{InvalidKind::Duplicate,InvalidKind::Reverse,InvalidKind::BelowCutoff}){
      for(auto position:{std::size_t{0},o.batch/2,o.batch-1}){
        auto points=generator.Invalid(o.batch,position,kind,1);
        auto begin=Clock::now();auto result=db->WriteBatch(points);
        samples.write_ms.push_back(Seconds(begin,Clock::now())*1000);
        if(result){std::cerr<<"invalid batch accepted\n";return 2;}
      }
    }
  }else if(o.mode=="query"){
    for(std::size_t i=0;i<o.readers;++i)workers.emplace_back(read_worker,i);
  }else{
    for(std::size_t i=0;i<o.writers;++i)workers.emplace_back(write_worker,i);
    if(o.mode=="mixed")for(std::size_t i=0;i<o.readers;++i)workers.emplace_back(read_worker,i);
  }
  std::thread maintainer;
  if(o.duration_seconds){
    maintainer=std::thread([&]{
      while(!go.load(std::memory_order_acquire))std::this_thread::yield();
      auto next_expire=start+std::chrono::seconds(o.expire_interval_seconds);
      while(Clock::now()<deadline&&writers_finished.load()<o.writers){
        std::this_thread::sleep_for(std::chrono::seconds(1));
        auto flushed=db->Flush();if(!flushed){std::lock_guard lock(error_mutex);
          error=flushed.error().message;break;}
        ++maintenance_flushes;
        if(maintenance_flushes.load()%10==0){auto compacted=db->Compact();
          if(!compacted){std::lock_guard lock(error_mutex);error=compacted.error().message;break;}
          ++maintenance_compactions;
        }
        if(o.expire_interval_seconds&&Clock::now()>=next_expire){
          auto new_cutoff=cutoff.load()+1;auto expired=db->ExpireBefore(new_cutoff);
          if(!expired){std::lock_guard lock(error_mutex);error=expired.error().message;break;}
          cutoff.store(new_cutoff);++expiration_count;
          next_expire+=std::chrono::seconds(o.expire_interval_seconds);
        }
      }
    });
  }
  go.store(true,std::memory_order_release);
  for(auto& worker:workers)worker.join();
  if(maintainer.joinable())maintainer.join();
  if(!error.empty()){std::cerr<<"workload failed: "<<error<<'\n';return 2;}
  auto workload_stop=Clock::now();
  auto workload_seconds=Seconds(start,workload_stop);
  double flush_seconds=0,compact_seconds=0;
  if(o.mode!="query"){
    auto begin=Clock::now();auto flushed=db->Flush();flush_seconds=Seconds(begin,Clock::now());
    if(!flushed){std::cerr<<"flush failed: "<<flushed.error().message<<'\n';return 2;}
    begin=Clock::now();auto compacted=db->Compact();compact_seconds=Seconds(begin,Clock::now());
    if(!compacted){std::cerr<<"compact failed: "<<compacted.error().message<<'\n';return 2;}
  }
  auto stop=Clock::now();getrusage(RUSAGE_SELF,&after);
  auto blocks_read=internal::ReadBlocks()-blocks_before;
  auto stats_hits=internal::BlockStatsHits()-stats_before;
  auto final_cutoff=cutoff.load();
  auto metrics=db->GetMetrics();
  scatter::Measurement scatter_scan(1);
  if(o.scatter_import && !scatter_scan.Run(*db))return 2;
  auto verify_begin=Clock::now();
  if(!Verify(*db,generators,final_cutoff)){std::cerr<<"correctness check failed\n";return 2;}
  auto correctness_seconds=Seconds(verify_begin,Clock::now());
  auto close_begin=Clock::now();db.reset();auto close_seconds=Seconds(close_begin,Clock::now());
  auto reopen_start=Clock::now();auto recovered=Engine::Open(path,config);
  auto recovery_open_ms=Seconds(reopen_start,Clock::now())*1000;
  if(!recovered){std::cerr<<"recovery open failed\n";return 2;}
  auto recovery_verify_begin=Clock::now();
  if(!Verify(*recovered.value(),generators,final_cutoff)){
    std::cerr<<"recovery check failed\n";return 2;}
  if(o.scatter_import && !scatter_scan.Verify(*recovered.value()))return 2;
  if(o.scatter_import)getrusage(RUSAGE_SELF,&after);
  auto recovery_verify_ms=Seconds(recovery_verify_begin,Clock::now())*1000;
  auto recovery_ms=recovery_open_ms+recovery_verify_ms;
  auto elapsed=Seconds(start,stop);
  auto cpu=[](const timeval& t){return t.tv_sec+t.tv_usec/1e6;};
  struct utsname machine{};uname(&machine);
  auto wal=WalBytes(path),disk=Filesize(path,"");
  auto segment_bytes=Filesize(path,".tsm"),segment_count=FileCount(path,".tsm");
  std::vector<std::uint64_t> shard_points(config.shard_count,0);
  std::uint64_t largest_series=0,total_series_points=0;
  for(const auto& generator:generators)for(std::size_t local=0;local<generator.LocalSeries();++local){
    auto count=generator.Counts()[local];
    shard_points[ShardForSeries(generator.SeriesAt(local),config)]+=count;
    largest_series=std::max(largest_series,count);total_series_points+=count;
  }
  auto numbers=[](const std::vector<std::uint64_t>& values){std::string result="[";
    for(std::size_t i=0;i<values.size();++i){if(i)result+=',';result+=std::to_string(values[i]);}
    return result+"]";};
  std::cout<<std::fixed<<std::setprecision(4)
    <<"{\"mode\":"<<Json(o.mode)<<",\"distribution\":"<<Json(o.scatter_import?"scatter":o.distribution)
    <<",\"seed\":"<<o.seed+repetition<<",\"repetition\":"<<repetition
    <<",\"root\":"<<Json(path.string())<<",\"machine\":"<<Json(machine.nodename)
    <<",\"release\":"<<Json(machine.release)
    <<",\"build\":"<<Json(
#ifdef NDEBUG
      "Release"
#else
      "Debug"
#endif
    )<<",\"shards\":8,\"window_ms\":"<<o.window_ms
    <<",\"query_concurrency_limit\":"<<config.query_concurrency_limit
    <<",\"maintenance_queue_limit\":"<<config.maintenance_queue_limit
    <<",\"memtable_soft_bytes\":"<<config.memtable_soft_bytes
    <<",\"memtable_hard_bytes\":"<<config.memtable_hard_bytes
    <<",\"writers\":"<<o.writers<<",\"readers\":"<<o.readers
    <<",\"series\":"<<o.series<<",\"batch\":"<<o.batch
    <<",\"batches\":"<<o.batches<<",\"queries_per_reader\":"<<o.queries
    <<",\"query_series\":"<<o.query_series<<",\"query_end\":"<<o.query_end
    <<",\"warmup_batches\":"<<o.warmup
    <<",\"flush_every_batches\":"<<o.flush_every_batches
    <<",\"duration_seconds\":"<<o.duration_seconds
    <<",\"expire_interval_seconds\":"<<o.expire_interval_seconds
    <<",\"expiration_count\":"<<expiration_count.load()
    <<",\"expire_cutoff\":"<<final_cutoff
    <<",\"visible_points\":"<<ExpectedVisible(generators,final_cutoff)
    <<",\"existing\":"<<(o.existing?"true":"false")
    <<",\"round_seconds\":"<<Seconds(run_begin,Clock::now())
    <<",\"query_returned_points\":"<<samples.returned
    <<",\"scan_wall_ms\":"<<Seconds(samples.read_begin,samples.read_end)*1000
    <<",\"write_span_ms\":"<<Seconds(samples.write_begin,samples.write_end)*1000
    <<",\"seconds\":"<<elapsed<<",\"points\":"<<samples.points
    <<",\"points_per_second\":"<<(elapsed>0?samples.points/elapsed:0)
    <<",\"batches_per_second\":"<<(elapsed>0?samples.write_ms.size()/elapsed:0)
    <<",\"write_p50_ms\":"<<Percentile(samples.write_ms,.50)
    <<",\"write_p95_ms\":"<<Percentile(samples.write_ms,.95)
    <<",\"write_p99_ms\":"<<Percentile(samples.write_ms,.99)
    <<",\"queries\":"<<samples.queries
    <<",\"queries_per_second\":"<<(elapsed>0?samples.queries/elapsed:0)
    <<",\"query_p50_ms\":"<<Percentile(samples.read_ms,.50)
    <<",\"query_p95_ms\":"<<Percentile(samples.read_ms,.95)
    <<",\"query_p99_ms\":"<<Percentile(samples.read_ms,.99)
    <<",\"query_open_p50_ms\":"<<Percentile(samples.query_open_ms,.50)
    <<",\"query_open_p95_ms\":"<<Percentile(samples.query_open_ms,.95)
    <<",\"query_consume_p50_ms\":"<<Percentile(samples.query_consume_ms,.50)
    <<",\"query_consume_p95_ms\":"<<Percentile(samples.query_consume_ms,.95)
    <<",\"next_p50_ms\":"<<Percentile(samples.next_ms,.50)
    <<",\"next_p95_ms\":"<<Percentile(samples.next_ms,.95)
    <<",\"next_p99_ms\":"<<Percentile(samples.next_ms,.99)
    <<",\"next_sample_stride\":64"
    <<",\"blocks_read\":"<<blocks_read<<",\"block_stats_hits\":"<<stats_hits
    <<",\"flush_seconds\":"<<flush_seconds<<",\"compact_seconds\":"<<compact_seconds
    <<",\"stage_open_seconds\":"<<open_seconds
    <<",\"stage_warmup_seconds\":"<<warmup_seconds
    <<",\"stage_preload_seconds\":"<<preload_seconds
    <<",\"stage_workload_seconds\":"<<workload_seconds
    <<",\"stage_final_flush_seconds\":"<<flush_seconds
    <<",\"stage_final_compaction_seconds\":"<<compact_seconds
    <<",\"stage_correctness_seconds\":"<<correctness_seconds
    <<",\"stage_close_seconds\":"<<close_seconds
    <<",\"stage_recovery_open_seconds\":"<<recovery_open_ms/1000
    <<",\"stage_recovery_verify_seconds\":"<<recovery_verify_ms/1000
    <<",\"maintenance_flushes\":"<<maintenance_flushes.load()
    <<",\"maintenance_compactions\":"<<maintenance_compactions.load()
    <<",\"recovery_ms\":"<<recovery_ms<<",\"peak_rss_kib\":"<<after.ru_maxrss
    <<",\"cpu_user_seconds\":"<<cpu(after.ru_utime)-cpu(before.ru_utime)
    <<",\"cpu_system_seconds\":"<<cpu(after.ru_stime)-cpu(before.ru_stime)
    <<",\"wal_bytes\":"<<wal<<",\"disk_bytes\":"<<disk
    <<",\"segment_bytes\":"<<segment_bytes<<",\"segment_count\":"<<segment_count
    <<",\"open_file_count\":"<<OpenFileCount()
    <<",\"shard_points\":"<<numbers(shard_points)
    <<",\"largest_series_fraction\":"<<(total_series_points?
         static_cast<double>(largest_series)/total_series_points:0)
    <<",\"shard_wal_bytes\":"<<numbers(metrics.shard_wal_bytes)
    <<",\"shard_fsync_count\":"<<numbers(metrics.shard_fsync_count)
    <<",\"shard_fsync_ns\":"<<numbers(metrics.shard_fsync_ns)
    <<",\"shard_requests\":"<<numbers(metrics.shard_requests)
    <<",\"commit_log_bytes\":"<<metrics.commit_log_bytes
    <<",\"commit_fsync_count\":"<<metrics.commit_fsync_count
    <<",\"commit_fsync_ns\":"<<metrics.commit_fsync_ns
    <<",\"coordinator_wait_ns\":"<<metrics.coordinator_wait_ns
    <<",\"validation_rejections\":"<<metrics.validation_rejections
    <<",\"group_commits\":"<<metrics.group_commits
    <<",\"grouped_write_requests\":"<<metrics.grouped_write_requests
    <<",\"max_write_group_size\":"<<metrics.max_write_group_size
    <<",\"max_parallel_shard_prepares\":"<<metrics.max_parallel_shard_prepares
    <<",\"stage_write_queue_ns\":"<<metrics.coordinator_wait_ns-stage_metrics_before.coordinator_wait_ns
    <<",\"stage_write_validate_reserve_ns\":"<<metrics.write_validation_reserve_ns-stage_metrics_before.write_validation_reserve_ns
    <<",\"stage_write_id_allocation_ns\":"<<metrics.write_id_allocation_ns-stage_metrics_before.write_id_allocation_ns
    <<",\"stage_write_prepare_wall_ns\":"<<metrics.write_prepare_wall_ns-stage_metrics_before.write_prepare_wall_ns
    <<",\"stage_write_commit_wall_ns\":"<<metrics.write_commit_wall_ns-stage_metrics_before.write_commit_wall_ns
    <<",\"stage_write_apply_publish_ns\":"<<metrics.write_apply_publish_ns-stage_metrics_before.write_apply_publish_ns
    <<",\"maintenance_queue_wait_ns\":"<<metrics.maintenance_queue_wait_ns
    <<",\"maintenance_requests_completed\":"<<metrics.maintenance_requests_completed
    <<",\"maintenance_enqueue_wait_ns\":"<<metrics.maintenance_enqueue_wait_ns
    <<",\"maintenance_queue_peak\":"<<metrics.maintenance_queue_peak
    <<",\"flush_segment_bytes_written\":"<<metrics.flush_segment_bytes_written
    <<",\"compaction_bytes_read\":"<<metrics.compaction_bytes_read
    <<",\"compaction_bytes_written\":"<<metrics.compaction_bytes_written
    <<",\"write_backpressure_ns\":"<<metrics.write_backpressure_ns
    <<",\"automatic_flushes\":"<<metrics.automatic_flushes
    <<",\"automatic_flush_failures\":"<<metrics.automatic_flush_failures
    <<",\"active_memtable_block_bytes\":"<<metrics.active_memtable_block_bytes
    <<",\"stage_query_permit_wait_ns\":"<<metrics.query_permit_wait_ns-stage_metrics_before.query_permit_wait_ns
    <<",\"stage_query_capture_ns\":"<<metrics.query_capture_ns-stage_metrics_before.query_capture_ns
    <<",\"active_queries\":"<<metrics.active_queries
    <<",\"peak_active_queries\":"<<metrics.peak_active_queries
    <<",\"stage_flush_wall_ns\":"<<metrics.flush_wall_ns-stage_metrics_before.flush_wall_ns
    <<",\"stage_compaction_wall_ns\":"<<metrics.compaction_wall_ns-stage_metrics_before.compaction_wall_ns
    <<",\"flush_operations\":"<<metrics.flush_operations-stage_metrics_before.flush_operations
    <<",\"compaction_operations\":"<<metrics.compaction_operations-stage_metrics_before.compaction_operations
    <<",\"logical_cpus\":"<<std::thread::hardware_concurrency()
    <<",\"source_revision\":\"untracked\"";
  if(o.scatter_import){
    std::cout<<",\"scatter\":{";
    scatter_scan.Print();
    std::cout<<'}';
  }
  std::cout
    <<",\"correctness\":true}"<<'\n';
  std::cerr<<o.mode<<" rep="<<repetition<<" points/s="<<(elapsed>0?samples.points/elapsed:0)
           <<" q/s="<<(elapsed>0?samples.queries/elapsed:0)<<" recovery_ms="<<recovery_ms<<'\n';
  return 0;
}
int main(int argc,char** argv){Options options;if(!Parse(argc,argv,options)){Usage();return 2;}
  if(options.course_plan) return PrintCoursePlan(options);
  if(!options.existing){
    if(fs::exists(options.root)){std::cerr<<"refusing existing benchmark root\n";return 2;}
    fs::create_directories(options.root);
  }
  for(std::size_t repeat=0;repeat<options.repeats;++repeat){
    auto child=fork();if(child<0){std::cerr<<"cannot fork repetition\n";return 2;}
    if(child==0){auto status=Run(options,repeat);std::cout.flush();std::cerr.flush();::_exit(status);}
    int status=0;if(waitpid(child,&status,0)!=child||!WIFEXITED(status)||WEXITSTATUS(status)!=0)
      return 2;
  }
}
