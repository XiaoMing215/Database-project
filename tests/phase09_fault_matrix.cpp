#include "fault_runner.h"
#include <filesystem>
#include <iostream>
#include <string>
#include <unistd.h>
#include <vector>

namespace fs=std::filesystem;
int main(int argc,char** argv){
  fs::path root;bool keep=false;
  if(argc==3&&std::string(argv[1])=="--root"){root=argv[2];keep=true;}
  else if(argc==1)root=fs::temp_directory_path()/("tsdb-phase09-matrix-"+std::to_string(getpid()));
  else {std::cerr<<"Usage: phase09_fault_matrix [--root NEW_DIRECTORY]\n";return 2;}
  if(fs::exists(root)){std::cerr<<"refusing existing root\n";return 2;}
  fs::create_directories(root);
  const std::vector<std::string> events={
    "after_prepare_route","after_prepare_encode","before_prepare_0","after_prepare_0","before_prepare_1","after_prepare_1",
    "before_commit","after_commit","after_apply","after_publish",
    "before_expire","after_expire","after_expire_publish",
    "after_segment","before_manifest","after_manifest","before_checkpoint","after_checkpoint",
    "after_compaction_plan","before_compaction_output","after_compaction_output","before_compaction_manifest",
    "after_compaction_manifest","after_compaction_checkpoint",
    "before_reclaim_delete","after_reclaim_delete"};
  std::size_t count=0;
  for(std::uint64_t seed:{42,43,44})for(const auto& event:events){
    auto result=tsdb::test::RunFaultCase(root,event,seed);
    std::cout<<"{\"event\":\""<<event<<"\",\"seed\":"<<seed
      <<",\"wal_bytes\":"<<result.wal_bytes<<",\"recovery_ms\":"<<result.recovery_ms
      <<",\"visible_points\":"<<result.visible_points
      <<",\"passed\":"<<(result.passed?"true":"false")<<"}"<<'\n';
    if(!result.passed){std::cerr<<"case failed "<<event<<" seed="<<seed<<": "<<result.error<<'\n';return 1;}
    ++count;
  }
  if(!keep)fs::remove_all(root);
  std::cerr<<"phase09_fault_matrix passed "<<count<<" independent crash cases\n";
  return count>=50?0:1;
}
