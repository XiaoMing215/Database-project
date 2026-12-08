#include "segment.h"
#include <filesystem>
#include <fstream>
#include <iostream>
#include <unistd.h>

using namespace tsdb;
using namespace tsdb::internal;
namespace fs=std::filesystem;
#define CHECK(x) do{if(!(x)){std::cerr<<__LINE__<<" failed: " #x<<'\n';return 1;}}while(false)
int main(){
  CHECK(WindowId(-1,10)==-1);CHECK(WindowId(-10,10)==-1);
  CHECK(WindowId(-11,10)==-2);CHECK(WindowId(0,10)==0);
  auto root=fs::temp_directory_path()/("tsdb-segment-"+std::to_string(getpid()));
  fs::remove_all(root);Config config{8,10};
  SeriesId id=1;auto shard=ShardForSeries(id,config);
  std::vector<DataPoint> points;
  for(int i=0;i<300;++i)points.push_back({id,-300+i,static_cast<double>(i)});
  auto invalid=WriteSegment(root,config,shard,-1,1,points);
  CHECK(!invalid&&invalid.error().code==ErrorCode::InvalidArgument);
  points.clear();for(int i=0;i<10;++i)points.push_back({id,-10+i,static_cast<double>(i)});
  auto written=WriteSegment(root,config,shard,-1,1,points);CHECK(written);
  auto read=ReadSegment(root,written.value());CHECK(read&&read.value().size()==10);
  for(int i=0;i<10;++i)CHECK(read.value()[i].timestamp==-10+i&&read.value()[i].value==i);
  auto path=root/written.value().relative_path;
  {
    std::fstream file(path,std::ios::binary|std::ios::in|std::ios::out);
    file.seekg(-1,std::ios::end);char byte=0;file.read(&byte,1);
    file.seekp(-1,std::ios::end);byte^=1;file.write(&byte,1);
  }
  auto corrupt=ReadSegment(root,written.value());CHECK(!corrupt&&corrupt.error().code==ErrorCode::CorruptLog);
  Config wide{8,1000};std::vector<DataPoint> many;
  for(int i=0;i<300;++i)many.push_back({id,i,static_cast<double>(i)});
  auto large=WriteSegment(root,wide,shard,0,2,many);CHECK(large);
  auto decoded=ReadSegment(root,large.value());CHECK(decoded&&decoded.value().size()==300);
  CHECK(decoded.value()[255].timestamp==255&&decoded.value()[256].timestamp==256);
  auto large_path=root/large.value().relative_path;
  {
    std::fstream file(large_path,std::ios::binary|std::ios::in|std::ios::out);
    file.seekg(64);char byte=0;file.read(&byte,1);
    file.seekp(64);byte^=1;file.write(&byte,1);
  }
  auto corrupt_data=ReadSegment(root,large.value());
  CHECK(!corrupt_data&&corrupt_data.error().code==ErrorCode::CorruptLog);
  fs::remove_all(root);std::cout<<"phase04_segment passed\n";
}
