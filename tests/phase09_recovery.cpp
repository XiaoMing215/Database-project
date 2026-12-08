#include <tsdb/engine.h>
#include "manifest.h"
#include <filesystem>
#include <fstream>
#include <iostream>
#include <string>
#include <cstdlib>
#include <cstdint>
#include <unistd.h>

using namespace tsdb;namespace fs=std::filesystem;
#define CHECK(x) do{if(!(x)){std::cerr<<__LINE__<<" failed: " #x<<'\n';return 1;}}while(false)
static void Append(const fs::path& path){std::ofstream out(path,std::ios::binary|std::ios::app);
  const char bytes[3]={'x','y','z'};out.write(bytes,3);}
static void CorruptLast(const fs::path& path){std::fstream file(path,std::ios::binary|std::ios::in|std::ios::out);
  file.seekg(-1,std::ios::end);char byte=0;file.read(&byte,1);
  file.seekp(-1,std::ios::end);byte^=1;file.write(&byte,1);}
static std::size_t Count(Engine& db){auto scan=db.Scan({1},0,100);if(!scan)return SIZE_MAX;
  std::size_t n=0;for(;;){auto next=scan.value()->Next();if(!next)return SIZE_MAX;
    if(!next.value())break;++n;}return n;}
int main(){
  auto root=fs::temp_directory_path()/("tsdb-phase09-recovery-"+std::to_string(getpid()));
  fs::remove_all(root);auto shard=ShardForSeries(1,Config{});
  auto generation=[&](const fs::path& path){auto cp=internal::ReadCheckpoint(path,8);return cp.value().log_generation;};
  auto wal=[&](const fs::path& path){return path/("shard-"+std::to_string(shard))/"WAL"/
      ("wal-"+std::to_string(generation(path))+".log");};
  auto commit=[&](const fs::path& path){return path/"COMMITLOG"/
      ("commit-"+std::to_string(generation(path))+".log");};
  for(const char* name:{"wal_tail","commit_tail"}){
    auto path=root/name;auto db=Engine::Open(path);CHECK(db&&db.value()->Put({1,1,1}));db.value().reset();
    auto log=std::string(name)=="wal_tail"?wal(path):commit(path);
    auto size=fs::file_size(log);Append(log);CHECK(fs::file_size(log)==size+3);
    auto recovered=Engine::Open(path);CHECK(recovered&&Count(*recovered.value())==1);
    CHECK(fs::file_size(log)==size);
  }
  for(const char* name:{"bad_prepare","bad_commit"}){
    auto path=root/name;auto db=Engine::Open(path);CHECK(db&&db.value()->Put({1,1,1}));db.value().reset();
    CorruptLast(std::string(name)=="bad_prepare"?wal(path):commit(path));
    auto recovered=Engine::Open(path);CHECK(!recovered&&recovered.error().code==ErrorCode::CorruptLog);
  }
  {
    auto path=root/"checkpoint_prefix";auto db=Engine::Open(path);CHECK(db);
    CHECK(db.value()->Put({1,1,1})&&db.value()->Flush());db.value().reset();
    CHECK(fs::file_size(wal(path))==0&&fs::file_size(commit(path))==0);
    auto recovered=Engine::Open(path);CHECK(recovered&&Count(*recovered.value())==1);
    CHECK(recovered.value()->Put({1,2,2}));recovered.value().reset();
    auto replayed=Engine::Open(path);CHECK(replayed&&Count(*replayed.value())==2);
  }
  {
    auto path=root/"invalid_checkpoint_offset";auto db=Engine::Open(path);CHECK(db);
    CHECK(db.value()->Put({1,1,1})&&db.value()->Flush());
    CHECK(db.value()->Put({1,2,2}));db.value().reset();
    auto checkpoint=internal::ReadCheckpoint(path,8);CHECK(checkpoint);
    checkpoint.value().commit_offset=fs::file_size(commit(path))+1;
    CHECK(internal::PublishCheckpoint(path,checkpoint.value()));
    auto reopened=Engine::Open(path);CHECK(!reopened&&reopened.error().code==ErrorCode::CorruptMetadata);
  }
  {
    auto path=root/"prepare_sync";auto db=Engine::Open(path);CHECK(db);
    setenv("TSDB_FAIL_SYNC_AT","prepare",1);auto failed=db.value()->Put({1,1,1});unsetenv("TSDB_FAIL_SYNC_AT");
    CHECK(!failed&&failed.error().code==ErrorCode::PersistenceError);
    auto fatal=db.value()->Put({1,1,1});CHECK(!fatal&&fatal.error().code==ErrorCode::Fatal);
    db.value().reset();auto recovered=Engine::Open(path);CHECK(recovered&&Count(*recovered.value())==0);
    CHECK(recovered.value()->Put({1,1,1}));
  }
  {
    auto path=root/"commit_sync";auto db=Engine::Open(path);CHECK(db);
    setenv("TSDB_FAIL_SYNC_AT","commit",1);auto unknown=db.value()->Put({1,1,1});unsetenv("TSDB_FAIL_SYNC_AT");
    CHECK(!unknown&&unknown.error().code==ErrorCode::OutcomeUnknown);
    auto fatal=db.value()->Put({1,1,1});CHECK(!fatal&&fatal.error().code==ErrorCode::Fatal);
    db.value().reset();auto recovered=Engine::Open(path);CHECK(recovered);
    auto count=Count(*recovered.value());CHECK(count==0||count==1);
    auto repeat=recovered.value()->Put({1,1,1});
    if(count==0)CHECK(repeat);else CHECK(!repeat&&repeat.error().code==ErrorCode::TimestampNotIncreasing);
  }
  {
    auto path=root/"expire_sync";auto db=Engine::Open(path);CHECK(db);
    setenv("TSDB_FAIL_SYNC_AT","expire",1);auto unknown=db.value()->ExpireBefore(10);unsetenv("TSDB_FAIL_SYNC_AT");
    CHECK(!unknown&&unknown.error().code==ErrorCode::OutcomeUnknown);
    db.value().reset();auto recovered=Engine::Open(path);CHECK(recovered);
    auto write=recovered.value()->Put({1,9,1});
    if(!write)CHECK(write.error().code==ErrorCode::BelowExpireCutoff);
  }
  fs::remove_all(root);std::cout<<"phase09_recovery passed\n";
}
