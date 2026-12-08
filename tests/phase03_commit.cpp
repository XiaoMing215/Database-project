#include <tsdb/engine.h>
#include "durable.h"
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <set>
#include <sys/wait.h>
#include <unistd.h>
#include <vector>

namespace fs=std::filesystem;
using namespace tsdb;
#define CHECK(x) do { if(!(x)) { std::cerr << __LINE__ << " failed: " #x << '\n'; std::exit(1); } } while(false)
static std::vector<DataPoint> CrossShard() {
  std::vector<DataPoint> points;
  std::set<std::uint32_t> shards;
  for(SeriesId id=1;id<10000 && shards.size()<8;++id) {
    auto shard=ShardForSeries(id,{});
    if(shards.insert(shard).second) points.push_back({id,10,static_cast<double>(id)});
  }
  CHECK(shards.size()==8);
  return points;
}
static int Child(const fs::path& directory,const char* event) {
  pid_t child=fork(); CHECK(child>=0);
  if(child==0) {
    setenv("TSDB_CRASH_AT",event,1);
    auto opened=Engine::Open(directory);
    if(!opened) ::_exit(91);
    auto points=CrossShard();
    auto written=opened.value()->WriteBatch(points);
    ::_exit(written ? 0 : 92);
  }
  int status=0; CHECK(waitpid(child,&status,0)==child);
  CHECK(WIFEXITED(status));
  return WEXITSTATUS(status);
}
int main() {
  auto root=fs::temp_directory_path()/("tsdb-phase03-"+std::to_string(getpid()));
  fs::remove_all(root);
  auto normal=root/"normal";
  auto first=Engine::Open(normal); CHECK(first);
  auto points=CrossShard();
  CHECK(first.value()->WriteBatch(points).value()==1);
  CHECK(first.value()->Put({99999,12,1.0}).value()==2);
  CHECK(first.value()->WriteBatch(points).error().code==ErrorCode::TimestampNotIncreasing);
  first.value().reset();
  auto reopened=Engine::Open(normal); CHECK(reopened);
  auto recovered_points=internal::RecoverSnapshotForTest(normal,{});
  CHECK(recovered_points && recovered_points.value().size()==points.size()+1);
  for(const auto& expected:points) {
    bool found=false;
    for(const auto& actual:recovered_points.value()) if(actual.series_id==expected.series_id &&
        actual.timestamp==expected.timestamp && actual.value==expected.value) found=true;
    CHECK(found);
  }
  CHECK(reopened.value()->WriteBatch(points).error().code==ErrorCode::TimestampNotIncreasing);
  CHECK(reopened.value()->Put({99999,13,1.0}).value()==3);
  reopened.value().reset();
  for(const auto* event:{"after_prepare","before_commit","after_commit","after_apply","after_publish"}) {
    auto path=root/event;
    CHECK(Engine::Open(path));
    CHECK(Child(path,event)==77);
    auto recovered=Engine::Open(path); CHECK(recovered);
    auto retry=recovered.value()->WriteBatch(points);
    if(std::string_view(event)=="after_prepare" || std::string_view(event)=="before_commit")
      CHECK(retry.ok());
    else CHECK(!retry && retry.error().code==ErrorCode::TimestampNotIncreasing);
  }
  for(std::uint32_t shard=0;shard<8;++shard) for(const auto* phase:{"before_prepare_","after_prepare_"}) {
    auto event=std::string(phase)+std::to_string(shard);
    auto path=root/event;
    CHECK(Engine::Open(path));
    CHECK(Child(path,event.c_str())==77);
    auto recovered=Engine::Open(path); CHECK(recovered);
    CHECK(recovered.value()->WriteBatch(points).value()==2);
  }
  auto damaged=root/"damaged";
  auto db=Engine::Open(damaged); CHECK(db);
  CHECK(db.value()->WriteBatch(points)); db.value().reset();
  fs::remove(damaged/("shard-"+std::to_string(ShardForSeries(points[0].series_id,{})))/"WAL"/"wal-0.log");
  auto corrupt=Engine::Open(damaged);
  CHECK(!corrupt && corrupt.error().code==ErrorCode::CorruptLog);
  auto bad_commit=root/"bad_commit";
  auto committed=Engine::Open(bad_commit); CHECK(committed);
  CHECK(committed.value()->Put({1,1,1})); committed.value().reset();
  auto commit_path=bad_commit/"COMMITLOG"/"commit-0.log";
  {
    std::fstream log(commit_path,std::ios::binary|std::ios::in|std::ios::out);
    log.seekg(-1,std::ios::end); char byte=0; log.read(&byte,1);
    log.seekp(-1,std::ios::end); byte^=1; log.write(&byte,1);
  }
  auto rejected=Engine::Open(bad_commit);
  CHECK(!rejected && rejected.error().code==ErrorCode::CorruptLog);
  fs::remove_all(root);
  std::cout << "phase03_commit passed\n";
}
