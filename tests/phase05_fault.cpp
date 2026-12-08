#include <tsdb/engine.h>
#include "segment_index.h"
#include "manifest.h"
#include "query.h"
#include <filesystem>
#include <fstream>
#include <iostream>
#include <unistd.h>

using namespace tsdb;namespace fs=std::filesystem;
#define CHECK(x) do{if(!(x)){std::cerr<<__LINE__<<" failed: " #x<<'\n';return 1;}}while(false)
int main(){
  auto root=fs::temp_directory_path()/("tsdb-phase05-fault-"+std::to_string(getpid()));fs::remove_all(root);
  Config config{8,1000};auto db=Engine::Open(root,config);CHECK(db);
  std::vector<DataPoint> batch;for(int t=0;t<300;++t)batch.push_back({1,t,static_cast<double>(t)});
  CHECK(db.value()->WriteBatch(batch));CHECK(db.value()->Flush());
  auto before=internal::BlockStatsHits();
  auto fast=db.value()->Aggregate({1},0,300,300,AggregateOperation::Count);CHECK(fast);
  auto bucket=fast.value()->Next();CHECK(bucket&&bucket.value());
  CHECK(std::get<std::uint64_t>(bucket.value()->result)==300);
  CHECK(internal::BlockStatsHits()>=before+2);
  auto cursor=db.value()->Scan({1},0,300);CHECK(cursor);
  auto manifest=internal::ReadManifest(root,1);CHECK(manifest&&manifest.value().size()==1);
  auto located=internal::LocateSegmentSeries(root,manifest.value()[0],{1},0,300);
  CHECK(located&&located.value().size()==1&&located.value()[0].blocks.size()==2);
  auto path=root/manifest.value()[0].relative_path;
  auto offset=located.value()[0].blocks[1].offset;
  {
    std::fstream file(path,std::ios::binary|std::ios::in|std::ios::out);
    file.seekg(offset);char byte=0;file.read(&byte,1);
    file.seekp(offset);byte^=1;file.write(&byte,1);
  }
  bool failed=false;for(int i=0;i<300;++i){auto next=cursor.value()->Next();
    if(!next){CHECK(next.error().code==ErrorCode::CorruptLog);failed=true;break;}
    CHECK(next.value());}
  CHECK(failed);cursor.value()->Close();CHECK(!cursor.value()->Next().value());
  db.value().reset();fs::remove_all(root);std::cout<<"phase05_fault passed\n";
}
