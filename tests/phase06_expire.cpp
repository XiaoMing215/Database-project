#include <tsdb/engine.h>
#include "manifest.h"
#include <filesystem>
#include <iostream>
#include <string_view>
#include <thread>
#include <atomic>
#include <sys/wait.h>
#include <unistd.h>

using namespace tsdb;namespace fs=std::filesystem;
#define CHECK(x) do{if(!(x)){std::cerr<<__LINE__<<" failed: " #x<<'\n';return 1;}}while(false)
int main(){
  auto root=fs::temp_directory_path()/("tsdb-phase06-expire-"+std::to_string(getpid()));fs::remove_all(root);
  for(const auto* event:{"before_expire","after_expire","after_expire_publish"}){
    auto path=root/event;pid_t child=fork();CHECK(child>=0);
    if(child==0){auto db=Engine::Open(path);if(!db)::_exit(91);
      setenv("TSDB_CRASH_AT",event,1);db.value()->ExpireBefore(10);::_exit(92);}
    int status=0;CHECK(waitpid(child,&status,0)==child&&WIFEXITED(status)&&WEXITSTATUS(status)==77);
    auto recovered=Engine::Open(path);CHECK(recovered);
    auto attempt=recovered.value()->Put({1,9,1});
    if(std::string_view(event)=="before_expire")CHECK(attempt.ok()&&attempt.value()==2);
    else CHECK(!attempt&&attempt.error().code==ErrorCode::BelowExpireCutoff);
  }
  auto only=root/"only";auto db=Engine::Open(only);CHECK(db);
  CHECK(db.value()->ExpireBefore(10).value()==1);
  CHECK(db.value()->Flush().value()==1);db.value().reset();
  auto only_checkpoint=internal::ReadCheckpoint(only,8);CHECK(only_checkpoint);
  fs::remove(only/"COMMITLOG"/("commit-"+std::to_string(only_checkpoint.value().log_generation)+".log"));
  auto recovered=Engine::Open(only);CHECK(recovered);
  CHECK(recovered.value()->ExpireBefore(10).value()==1);
  auto below=recovered.value()->Put({1,9,1});CHECK(!below&&below.error().code==ErrorCode::BelowExpireCutoff);
  auto data_path=root/"data_then_expire";
  auto data=Engine::Open(data_path);CHECK(data);
  CHECK(data.value()->Put({1,1,1}).value()==1);
  CHECK(data.value()->Flush().value()==1);
  CHECK(data.value()->ExpireBefore(10).value()==2);
  CHECK(data.value()->Put({1,10,2}).value()==3);
  setenv("TSDB_FAIL_CLEAR_PREPARE","1",1);
  auto failed_flush=data.value()->Flush();
  unsetenv("TSDB_FAIL_CLEAR_PREPARE");
  CHECK(!failed_flush&&failed_flush.error().code==ErrorCode::PersistenceError);
  auto unchanged=internal::ReadCheckpoint(data_path,8);
  CHECK(unchanged&&unchanged.value().generation==1&&unchanged.value().version==1);
  CHECK(data.value()->Flush().value()==3);
  data.value().reset();
  auto data_checkpoint=internal::ReadCheckpoint(data_path,8);CHECK(data_checkpoint);
  fs::remove(data_path/"COMMITLOG"/("commit-"+std::to_string(data_checkpoint.value().log_generation)+".log"));
  auto after_checkpoint=Engine::Open(data_path);CHECK(after_checkpoint);
  CHECK(after_checkpoint.value()->ExpireBefore(10).value()==2);
  auto old=after_checkpoint.value()->Scan({1},0,20);CHECK(old);
  auto retained=old.value()->Next();CHECK(retained&&retained.value()&&retained.value()->timestamp==10);
  CHECK(!old.value()->Next().value());
  CHECK(after_checkpoint.value()->Put({1,11,2}).value()==4);
  auto race_path=root/"race";auto race=Engine::Open(race_path);CHECK(race);
  std::atomic<bool> start{false};Result<CommitVersion> write=Result<CommitVersion>::Failure(ErrorCode::Fatal,"unset");
  std::thread writer([&]{while(!start.load()){}write=race.value()->Put({1,9,1});});
  start=true;auto expired=race.value()->ExpireBefore(10);writer.join();CHECK(expired);
  if(write)CHECK(write.value()<expired.value());
  else CHECK(write.error().code==ErrorCode::BelowExpireCutoff);
  race.value().reset();auto race_reopen=Engine::Open(race_path);CHECK(race_reopen);
  auto old_after=race_reopen.value()->Scan({1},0,10);CHECK(old_after&&!old_after.value()->Next().value());
  recovered.value().reset();fs::remove_all(root);std::cout<<"phase06_expire passed\n";
}
