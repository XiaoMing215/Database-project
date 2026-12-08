#include <tsdb/engine.h>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <iostream>
#include <sys/resource.h>
#include <sys/wait.h>
#include <unistd.h>

using namespace tsdb;
int main(int argc,char** argv){
  if(argc!=3){std::cerr<<"Usage: crash_probe DB_DIRECTORY WINDOW_MS\n";return 2;}
  auto root=std::filesystem::path(argv[1]);Config config{8,std::stoll(argv[2])};
  pid_t child=fork();if(child<0)return 2;
  if(child==0){auto db=Engine::Open(root,config);if(!db)::_exit(90);
    setenv("TSDB_CRASH_AT","after_commit",1);
    db.value()->Put({10001,1'000'000'000,1});::_exit(91);}
  int status=0;if(waitpid(child,&status,0)!=child||!WIFEXITED(status)||WEXITSTATUS(status)!=77){
    std::cerr<<"crash injection did not fire\n";return 2;}
  auto start=std::chrono::steady_clock::now();auto recovered=Engine::Open(root,config);
  auto opened=std::chrono::steady_clock::now();if(!recovered){
    std::cerr<<"recovery failed: "<<recovered.error().message<<'\n';return 2;}
  auto scan=recovered.value()->Scan({10001},0,1'000'000'001);if(!scan)return 2;
  auto first=scan.value()->Next();if(!first||!first.value()||first.value()->series_id!=10001||
      first.value()->timestamp!=1'000'000'000)return 2;
  auto end=scan.value()->Next();if(!end||end.value())return 2;
  struct rusage usage{};getrusage(RUSAGE_SELF,&usage);
  std::cout<<"{\"recovery_open_ms\":"
    <<std::chrono::duration<double,std::milli>(opened-start).count()
    <<",\"peak_rss_kib\":"<<usage.ru_maxrss<<",\"committed_after_crash\":true}"<<'\n';
}
