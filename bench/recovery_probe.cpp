#include <tsdb/engine.h>
#include <chrono>
#include <filesystem>
#include <iostream>
#include <set>
#include <string>
#include <sys/resource.h>

using namespace tsdb;
using Clock=std::chrono::steady_clock;
int main(int argc,char** argv){
  if(argc!=4){std::cerr<<"Usage: recovery_probe DB_DIRECTORY WINDOW_MS EXPECTED_POINTS\n";return 2;}
  auto root=std::filesystem::path(argv[1]);auto window=std::stoll(argv[2]);
  auto expected=std::stoull(argv[3]);
  auto start=Clock::now();auto db=Engine::Open(root,Config{8,window});
  auto opened=Clock::now();
  if(!db){std::cerr<<"open failed: "<<db.error().message<<'\n';return 2;}
  std::set<SeriesId> ids;for(SeriesId id=1;id<=10000;++id)ids.insert(id);
  auto scan=db.value()->Scan(ids,0,INT64_MAX);if(!scan)return 2;
  std::uint64_t count=0;std::int64_t previous_time=INT64_MIN;SeriesId previous_id=0;
  for(;;){auto next=scan.value()->Next();if(!next)return 2;if(!next.value())break;
    auto point=*next.value();if(point.timestamp<previous_time||
      (point.timestamp==previous_time&&point.series_id<=previous_id))return 2;
    previous_time=point.timestamp;previous_id=point.series_id;++count;
  }
  auto end=Clock::now();struct rusage usage{};getrusage(RUSAGE_SELF,&usage);
  if(count!=expected){std::cerr<<"expected "<<expected<<" points, got "<<count<<'\n';return 2;}
  std::cout<<"{\"points\":"<<count<<",\"open_ms\":"
    <<std::chrono::duration<double,std::milli>(opened-start).count()
    <<",\"scan_ms\":"<<std::chrono::duration<double,std::milli>(end-opened).count()
    <<",\"peak_rss_kib\":"<<usage.ru_maxrss<<",\"correctness\":true}"<<'\n';
}
