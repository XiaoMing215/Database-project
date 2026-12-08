#include "workloads.h"
#include <tsdb/config.h>
#include <algorithm>
#include <iostream>
#include <map>
#include <set>

using namespace tsdb;using namespace tsdb::bench;
#define CHECK(x) do{if(!(x)){std::cerr<<__LINE__<<" failed: " #x<<'\n';return 1;}}while(false)
int main(){
  for(auto distribution:{Distribution::Uniform,Distribution::HotOne,
      Distribution::HotOnePercent,Distribution::HotTenPercent}){
    std::map<SeriesId,std::int64_t> last;std::set<SeriesId> ids;
    for(std::size_t writer=0;writer<4;++writer){
      Workload generator(42,10000,4,writer,distribution);
      for(int batch=0;batch<3;++batch)for(const auto& point:generator.Next(5000)){
        CHECK(!ids.contains(point.series_id)||point.timestamp>last[point.series_id]);
        CHECK((point.series_id-1)%4==writer);
        last[point.series_id]=point.timestamp;ids.insert(point.series_id);
      }
    }
    CHECK(!last.empty());
  }
  Workload generator(7,20,1,0,Distribution::Uniform);
  generator.Next(100);
  auto before=generator.Counts();
  for(auto kind:{InvalidKind::Duplicate,InvalidKind::Reverse,InvalidKind::BelowCutoff})
    for(auto position:{std::size_t{0},std::size_t{5},std::size_t{9}}){
      auto points=generator.Invalid(10,position,kind,1);CHECK(generator.Counts()==before);
      auto& bad=points[position];
      if(kind==InvalidKind::BelowCutoff)CHECK(bad.timestamp<1);
      else{
        std::int64_t base=static_cast<std::int64_t>(before[bad.series_id-1]);
        for(std::size_t i=0;i<position;++i)if(points[i].series_id==bad.series_id)
          base=points[i].timestamp;
        CHECK(bad.timestamp<=base);
      }
    }
  bool threw=false;try{Workload invalid(1,1,0,0,Distribution::Uniform);}catch(...){threw=true;}
  CHECK(threw);
  std::cout<<"phase08_workloads passed\n";
}
