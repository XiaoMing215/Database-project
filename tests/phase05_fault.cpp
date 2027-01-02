#include <tsdb/engine.h>
#include "segment_index.h"
#include "manifest.h"
#include "query.h"
#include "query_runs.h"
#include <sys/wait.h>
#include <csignal>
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
  db.value().reset();
  {
    // Even a one-block arena must handle more than 64 simultaneous heads.
    // The first 7 rows are outside the requested range in every disk block.
    Config cfg{1,10000};cfg.query_decode_bytes=8192;
    auto path=root/"runs";
    std::set<SeriesId> ids;
    std::vector<DataPoint> data;
    for(SeriesId id=1;id<=140;++id){
      ids.insert(id);
      for(int t=0;t<256;++t)data.push_back({id,t,double(t+id)});
    }
    auto e=Engine::Open(path,cfg);CHECK(e);
    CHECK(e.value()->WriteBatch(data));CHECK(e.value()->Flush());
    CHECK(e.value()->Put({1,256,257}));
    auto scan=e.value()->Scan(ids,7,257);CHECK(scan);
    auto agg=e.value()->Aggregate(ids,7,250,243,AggregateOperation::Count);CHECK(agg);
    CHECK(e.value()->GetMetrics().query_spill_runs>=64);
    CHECK(e.value()->ExpireBefore(150));CHECK(e.value()->Compact());
    for(int t=7;t<256;++t)for(auto id:ids){
      auto p=scan.value()->Next();CHECK(p&&p.value());
      CHECK(p.value()->timestamp==t&&p.value()->series_id==id&&p.value()->value==double(id+t));
    }
    auto last=scan.value()->Next();CHECK(last&&last.value()&&last.value()->timestamp==256);
    auto end=scan.value()->Next();CHECK(end&&!end.value());
    for(auto id:ids){
      auto p=agg.value()->Next();CHECK(p&&p.value()&&p.value()->series_id==id);
      CHECK(std::get<std::uint64_t>(p.value()->result)==243);
    }
    agg.value()->Close();
    auto early=e.value()->Scan(ids,150,257);CHECK(early);
    CHECK(early.value()->Next().value());early.value()->Close();
    CHECK(e.value()->GetMetrics().query_source_bytes_active==0);
    CHECK(e.value()->GetMetrics().active_queries==0);
    CHECK(e.value()->GetMetrics().query_spill_bytes>0);
    e.value().reset();

    // Crash with live scratch runs. The private file is already unlinked.
    auto pid=fork();CHECK(pid>=0);
    if(!pid){
      auto child=Engine::Open(path,cfg);if(!child)::_exit(90);
      auto live=child.value()->Scan(ids,151,230);if(!live)::_exit(91);
      auto row=live.value()->Next();if(!row||!row.value())::_exit(92);
      if(!child.value()->GetMetrics().query_spill_runs)::_exit(93);
      ::kill(::getpid(),SIGKILL);::_exit(94);
    }
    int status=0;CHECK(waitpid(pid,&status,0)==pid&&WIFSIGNALED(status)&&WTERMSIG(status)==SIGKILL);
    for(const auto& f:fs::directory_iterator(path))
      CHECK(!f.path().filename().string().starts_with(".query-"));
    auto again=Engine::Open(path,cfg);CHECK(again);
    auto visible=again.value()->Scan(ids,0,257);CHECK(visible);
    for(int t=150;t<256;++t)for(auto id:ids){
      auto p=visible.value()->Next();CHECK(p&&p.value()&&p.value()->timestamp==t&&p.value()->series_id==id);
    }
    auto tail=visible.value()->Next();CHECK(tail&&tail.value()&&tail.value()->timestamp==256);
    auto eof=visible.value()->Next();CHECK(eof&&!eof.value());
    internal::QueryRuns bad;
    auto invalid=bad.Add(path/"nonexistent",[](auto){return false;});
    CHECK(!invalid&&invalid.error().code==ErrorCode::PersistenceError);
  }
  {
    const auto dir=root/"read-limits";
    fs::create_directories(dir);
    internal::Checkpoint cp;cp.shard_offsets.resize(1);cp.version=1;
    cp.highwater.emplace_back(42,99);
    CHECK(internal::PublishCheckpoint(dir,cp));
    cp.version=2;
    cp.highwater.resize(1000001);
    auto too_many=internal::PublishCheckpoint(dir,cp);
    CHECK(!too_many&&too_many.error().code==ErrorCode::ResourceExhausted);
    cp.highwater.resize(420000);
    for(std::size_t i=0;i<cp.highwater.size();++i)
      cp.highwater[i]={UINT64_MAX-500000+i,INT64_MIN};
    auto too_large=internal::PublishCheckpoint(dir,cp);
    CHECK(!too_large&&too_large.error().code==ErrorCode::ResourceExhausted);
    auto prior=internal::ReadCheckpoint(dir,1);
    CHECK(prior&&prior.value().version==1&&prior.value().highwater.size()==1);
    std::vector<DataPoint> sparse((64*1024*1024-16)/88+1);
    for(std::size_t i=0;i<sparse.size();++i)sparse[i]={i,1,0};
    auto part=internal::WriteSegment(dir,Config{1,1000},0,0,1,std::move(sparse));
    CHECK(!part&&part.error().code==ErrorCode::ResourceExhausted);
    CHECK(!fs::exists(dir/"shard-0"));
  }
  fs::remove_all(root);std::cout<<"phase05_fault passed\n";
}
