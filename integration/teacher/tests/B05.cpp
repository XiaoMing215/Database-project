#include <sys/mman.h>
#include <barrier>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <iostream>
#include <mutex>
#include <string>
#include <thread>
#include <vector>
#include "tsdb/engine.h"

namespace {
void check(bool ok, const std::string& msg) { if (!ok) { std::cerr << "B05 failure: " << msg << "\n"; std::exit(1); } }
using Point = tsdb::DataPoint;
std::size_t count(tsdb::Engine& e, std::uint64_t sid, std::int64_t lo, std::int64_t hi) {
  auto s=e.Scan({sid},lo,hi); check(s.ok(),"scan: "+s.status().message); std::size_t n=0;
  for (;;) { auto x=s.value()->Next(); check(x.ok(),"next: "+x.status().message); if(!x.value()) break; ++n; }
  s.value()->Close(); return n;
}
void run(const std::filesystem::path& root) {
  tsdb::EngineOptions o; o.data_dir=(root/"db").string(); o.memory_limit_bytes=64ULL*1024*1024; o.cpu_limit_cores=4; o.sync_writes=true;
  auto opened=tsdb::OpenEngine(o); check(opened.ok(),"open: "+opened.status().message); auto& e=*opened.value();
  constexpr std::size_t W=4,N=100000; constexpr std::uint64_t S=100; constexpr std::int64_t T=10000;
  for(std::size_t i=0;i<W;++i) check(e.Put(Point{S+i,1,1}).ok(),"seed failed");
  check(e.Put(Point{9001,1,1}).ok(),"duplicate seed failed"); check(e.Put(Point{9000,1,1}).ok(),"expire seed failed");
  std::barrier gate(static_cast<std::ptrdiff_t>(W)); std::mutex mu; std::vector<std::string> errors; std::vector<std::uint64_t> vers(W); std::vector<std::thread> ts;
  for(std::size_t w=0;w<W;++w) ts.emplace_back([&,w] { std::vector<Point> p; p.reserve(N); for(std::size_t i=0;i<N;++i) p.push_back(Point{S+w,T+static_cast<std::int64_t>(i),static_cast<double>(i)}); gate.arrive_and_wait(); auto r=e.WriteBatch(tsdb::DataPointSpan(p.data(),p.size())); if(!r.ok()){std::lock_guard l(mu);errors.push_back(r.status().message);} else vers[w]=r.value(); });
  for(auto& t:ts)t.join(); check(errors.empty(),errors.empty()?"":"writer: "+errors.front());
  for(std::size_t w=0;w<W;++w){check(vers[w]!=0,"empty commit version");check(count(e,S+w,0,200000)==N+1,"concurrent points mismatch");}
  for(std::size_t i=0;i<W;++i)for(std::size_t j=i+1;j<W;++j)check(vers[i]!=vers[j],"commit version reused");
  const Point dup[]={{9001,2000,2},{9001,2000,3}}; auto dr=e.WriteBatch(tsdb::DataPointSpan(dup,2)); check(!dr.ok()&&dr.status().code==tsdb::ErrorCode::kOutOfOrderTimestamp,"duplicate error"); check(count(e,9001,0,3000)==1,"duplicate leaked"); check(e.Put(Point{9001,2000,2}).ok(),"duplicate retry failed");
  check(e.ExpireBefore(5000).ok(),"expire failed"); const Point mix[]={{9000,4999,4},{9000,6000,6}}; auto mr=e.WriteBatch(tsdb::DataPointSpan(mix,2)); check(!mr.ok()&&mr.status().code==tsdb::ErrorCode::kExpiredTimestamp,"cutoff error"); check(count(e,9000,5000,7000)==0,"cutoff leaked"); check(e.Put(Point{9000,6000,6}).ok(),"cutoff retry failed");
  const std::size_t hard=o.memory_limit_bytes/2, np=hard/sizeof(Point)+1, bytes=np*sizeof(Point); void* m=::mmap(nullptr,bytes,PROT_READ,MAP_PRIVATE|MAP_ANONYMOUS,-1,0); check(m!=MAP_FAILED,"mmap failed"); auto xr=e.WriteBatch(tsdb::DataPointSpan(static_cast<const Point*>(m),np)); check(::munmap(m,bytes)==0,"munmap failed"); check(!xr.ok()&&xr.status().code==tsdb::ErrorCode::kResourceExhausted,"oversize error"); check(count(e,9000,5000,7000)==1,"oversize changed db"); check(e.Close().ok(),"close failed");
  auto re=tsdb::OpenEngine(o); check(re.ok(),"reopen: "+re.status().message); for(std::size_t w=0;w<W;++w)check(count(*re.value(),S+w,5000,200000)==N,"reopen lost points"); check(count(*re.value(),9000,5000,7000)==1,"reopen cutoff mismatch"); check(count(*re.value(),9001,0,3000)==0,"reopen duplicate mismatch"); check(re.value()->Close().ok(),"reclose failed");
  std::cout<<"B05 passed writers="<<W<<" points_per_writer="<<N<<" inflight_total_bytes="<<(W*N*sizeof(Point))<<" single_batch_hard_bytes="<<hard<<"\n";
}
}
int main(int argc,char** argv){check(argc==2,"usage: B05 <temporary-directory>"); std::filesystem::create_directories(argv[1]); run(argv[1]);}
