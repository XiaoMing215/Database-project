#include <tsdb/engine.h>
#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <iostream>
#include <set>
#include <string>
#include <fcntl.h>
#include <sys/file.h>
#include <sys/wait.h>
#include <unistd.h>
#include <vector>

using namespace tsdb;
namespace fs=std::filesystem;
struct Options { fs::path root; std::size_t series=100,batch=10,batches=5; };
static bool Number(const char* s,std::size_t& out){char* e=nullptr;auto v=std::strtoull(s,&e,10);if(!s||*s==0||*e!=0)return false;out=static_cast<std::size_t>(v);return v>0;}
static bool WriteAll(int fd,const void* data,std::size_t size){auto p=static_cast<const char*>(data);while(size){auto n=::write(fd,p,size);if(n<0&&errno==EINTR)continue;if(n<=0)return false;p+=n;size-=static_cast<std::size_t>(n);}return true;}
static bool ReadAll(int fd,void* data,std::size_t size){auto p=static_cast<char*>(data);while(size){auto n=::read(fd,p,size);if(n<0&&errno==EINTR)continue;if(n<=0)return false;p+=n;size-=static_cast<std::size_t>(n);}return true;}
static std::vector<DataPoint> MakeBatch(std::size_t writer,std::size_t series,std::size_t batch,std::size_t round){
  std::vector<DataPoint> points;points.reserve(batch);
  for(std::size_t i=0;i<batch;++i){auto local=(round*batch+i)/(series/4+1);auto id=static_cast<SeriesId>(writer+1+4*local);if(id>series)id=static_cast<SeriesId>(writer+1);auto timestamp=static_cast<std::int64_t>(round*batch+i+1);points.push_back({id,timestamp,static_cast<double>(timestamp)});}return points;
}
static bool Send(int fd,const std::vector<DataPoint>& points){std::uint32_t n=static_cast<std::uint32_t>(points.size());return WriteAll(fd,&n,sizeof(n))&&WriteAll(fd,points.data(),points.size()*sizeof(DataPoint));}
static bool Receive(int fd,std::vector<DataPoint>& points){std::uint32_t n=0;if(!ReadAll(fd,&n,sizeof(n))||n>1000000)return false;points.resize(n);return ReadAll(fd,points.data(),points.size()*sizeof(DataPoint));}
static void Usage(){std::cerr<<"mp_write_bench --root DIR [--series N] [--batch N] [--batches N]\n";}
int main(int argc,char** argv){Options o;for(int i=1;i<argc;++i){std::string k=argv[i];if(k=="--root"&&i+1<argc)o.root=argv[++i];else if((k=="--series"||k=="--batch"||k=="--batches")&&i+1<argc){std::size_t v=0;if(!Number(argv[++i],v)){Usage();return 2;}if(k=="--series")o.series=v;else if(k=="--batch")o.batch=v;else o.batches=v;}else{Usage();return 2;}}
  if(o.root.empty()||o.series<4||o.series%4!=0){Usage();return 2;}std::error_code ec;if(fs::exists(o.root)){std::cerr<<"refusing existing root\n";return 2;}fs::create_directories(o.root,ec);if(ec)return 2;
  auto lease_path=o.root;lease_path += ".coordinator.lock";int lease=::open(lease_path.c_str(),O_RDWR|O_CREAT|O_CLOEXEC,0644);if(lease<0||::flock(lease,LOCK_EX|LOCK_NB)!=0){std::cerr<<"coordinator lease unavailable\n";return 2;}
  int pipes[3][2];for(auto& p:pipes)if(::pipe(p)!=0)return 2;std::vector<pid_t> children;
  for(std::size_t writer=1;writer<4;++writer){auto pid=::fork();if(pid<0)return 2;if(pid==0){for(std::size_t j=0;j<3;++j){::close(pipes[j][0]);if(j!=writer-1)::close(pipes[j][1]);}auto fd=pipes[writer-1][1];for(std::size_t round=0;round<o.batches;++round){auto points=MakeBatch(writer,o.series,o.batch,round);if(!Send(fd,points))::_exit(3);}::close(fd);::_exit(0);}children.push_back(pid);}
  for(auto& p:pipes)::close(p[1]);Config config{8,3'600'000};auto opened=Engine::Open(o.root,config);if(!opened){std::cerr<<opened.error().message<<'\n';return 2;}auto db=std::move(opened.value());auto start=std::chrono::steady_clock::now();std::uint64_t points=0;
  std::size_t barrier_rounds=0;for(std::size_t round=0;round<o.batches;++round){std::vector<std::vector<DataPoint>> group;group.reserve(4);group.push_back(MakeBatch(0,o.series,o.batch,round));for(int writer=0;writer<3;++writer){std::vector<DataPoint> batch;if(!Receive(pipes[writer][0],batch)){std::cerr<<"producer protocol failure\n";return 2;}group.push_back(std::move(batch));}++barrier_rounds;for(auto& batch:group){auto result=db->WriteBatch(batch);if(!result){std::cerr<<"write failed: "<<result.error().message<<'\n';return 2;}points+=batch.size();}}
  for(auto& p:pipes)::close(p[0]);for(auto pid:children){int status=0;if(::waitpid(pid,&status,0)!=pid||!WIFEXITED(status)||WEXITSTATUS(status)!=0)return 2;}if(!db->Flush()){std::cerr<<"flush failed\n";return 2;}
  std::set<SeriesId> ids;for(SeriesId id=1;id<=o.series;++id)ids.insert(id);auto cursor=db->Scan(ids,0,INT64_MAX);if(!cursor)return 2;std::uint64_t seen=0;for(;;){auto next=cursor.value()->Next();if(!next)return 2;if(!next.value())break;++seen;}cursor.value()->Close();auto elapsed=std::chrono::duration<double>(std::chrono::steady_clock::now()-start).count();db.reset();auto reopened=Engine::Open(o.root,config);if(!reopened)return 2;auto recovered=reopened.value()->Scan(ids,0,INT64_MAX);if(!recovered)return 2;std::uint64_t recovered_points=0;for(;;){auto next=recovered.value()->Next();if(!next)return 2;if(!next.value())break;++recovered_points;}recovered.value()->Close();::flock(lease,LOCK_UN);::close(lease);std::cout<<"{\"processes\":4,\"batches\":"<<o.batches<<",\"barrier_rounds\":"<<barrier_rounds<<",\"batch_size\":"<<o.batch<<",\"points\":"<<points<<",\"visible_points\":"<<seen<<",\"recovered_points\":"<<recovered_points<<",\"seconds\":"<<elapsed<<",\"correctness\":"<<(seen==points&&recovered_points==points?"true":"false")<<"}\n";return seen==points&&recovered_points==points?0:2;}
