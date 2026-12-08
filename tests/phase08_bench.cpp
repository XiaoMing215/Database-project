#include <filesystem>
#include <iostream>
#include <string>
#include <sys/wait.h>
#include <unistd.h>

namespace fs=std::filesystem;
#define CHECK(x) do{if(!(x)){std::cerr<<__LINE__<<" failed: " #x<<'\n';return 1;}}while(false)
static bool Run(const std::string& binary,const fs::path& root,const char* mode,
                const char* duration="0"){
  int output[2];if(pipe(output)!=0)return false;
  pid_t child=fork();if(child<0)return false;
  if(child==0){close(output[0]);if(dup2(output[1],STDOUT_FILENO)<0)::_exit(89);close(output[1]);
    auto path=root.string();execl(binary.c_str(),binary.c_str(),"--root",path.c_str(),
    "--mode",mode,"--distribution","hot1pct","--writers","4","--readers","16",
    "--series","100","--batch","100","--batches","2","--queries","2",
    "--warmup","2","--repeats","3","--duration-seconds",duration,
    static_cast<char*>(nullptr));::_exit(90);}
  close(output[1]);std::string text;char buffer[4096];
  for(;;){auto count=read(output[0],buffer,sizeof(buffer));if(count<=0)break;text.append(buffer,count);}
  close(output[0]);int status=0;return waitpid(child,&status,0)==child&&WIFEXITED(status)&&
    WEXITSTATUS(status)==0&&text.find("\"correctness\":true")!=std::string::npos&&
    text.find("\"stage_write_prepare_wall_ns\"")!=std::string::npos&&
    text.find("\"stage_query_capture_ns\"")!=std::string::npos&&
    text.find("\"stage_correctness_seconds\"")!=std::string::npos;
}
int main(int argc,char** argv){CHECK(argc==2);
  auto root=fs::temp_directory_path()/("tsdb-phase08-bench-"+std::to_string(getpid()));
  fs::remove_all(root);CHECK(Run(argv[1],root/"mixed","mixed"));
  CHECK(Run(argv[1],root/"query","query"));
  CHECK(Run(argv[1],root/"invalid","invalid"));
  CHECK(Run(argv[1],root/"duration","mixed","2"));
  fs::remove_all(root);std::cout<<"phase08_bench passed\n";
}
