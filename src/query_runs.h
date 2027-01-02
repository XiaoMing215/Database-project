#pragma once
#include <algorithm>
#include <array>
#include <cerrno>
#include <cstdlib>
#include <type_traits>
#include <filesystem>
#include <fcntl.h>
#include <memory>
#include <utility>
#include <vector>
#include <unistd.h>
#include "tsdb/types.h"

namespace tsdb::internal {

// Bounded external merge for a cursor with too many overlapping blocks.
// The file is private to the cursor, never published in the Manifest.
// Records are transient native DataPoints, not a persistent storage format.
class QueryRuns {
  static_assert(std::is_trivially_copyable_v<DataPoint>);
  static constexpr std::size_t kMaxRuns=64;
  static constexpr std::size_t kPage=4096;
  struct Reader {
    std::uint64_t begin,offset,end;
    std::array<DataPoint,128> buffer;
    std::size_t pos=0,size=0;
    const DataPoint& head()const{return buffer[pos];}
    std::uint64_t remaining()const{return end-offset+(size-pos)*sizeof(DataPoint);}
  };
  using Heap=std::vector<std::unique_ptr<Reader>>;
  struct Later {
    bool operator()(const auto& a,const auto& b)const{
      const auto& x=a->head();const auto& y=b->head();
      return std::pair{x.timestamp,x.series_id}>std::pair{y.timestamp,y.series_id};
    }
  };
 public:
  QueryRuns()=default;
  QueryRuns(const QueryRuns&)=delete;
  QueryRuns& operator=(const QueryRuns&)=delete;
  ~QueryRuns(){Close();}
  bool empty()const{return runs_.empty();}
  const DataPoint& head()const{return runs_.front()->head();}
  bool Advance(){return Advance(runs_);}
  void Close()noexcept{
    runs_.clear();
    if(fd_>=0){::close(fd_);fd_=-1;}
    tail_=0;
  }

  // The producer emits one sorted run of *only* the unread disk points.
  // It must not consume previously written runs, the MemTable or future pages.
  template<class Producer>
  Result<std::uint64_t> Add(const std::filesystem::path& root,Producer produce){
    using Output=Result<std::uint64_t>;
    if(fd_<0&&!Open(root))return Output::Failure(ErrorCode::PersistenceError,
        "cannot open private query scratch file");
    if(runs_.empty()){
      if(tail_&&::ftruncate(fd_,0)!=0)return Output::Failure(ErrorCode::PersistenceError,
          "cannot truncate query scratch file");
      tail_=0;
    }
    auto before=total_written_;
    // Keep the fan-in bounded. Merge the smallest runs first to avoid
    // repeatedly rewriting a large, long-lived run.
    if(runs_.size()==kMaxRuns){
      std::sort(runs_.begin(),runs_.end(),[](const auto& a,const auto& b){
        return a->remaining()>b->remaining();});
      Heap small;
      while(runs_.size()>kMaxRuns/2){
        small.push_back(std::move(runs_.back()));runs_.pop_back();
      }
      std::make_heap(runs_.begin(),runs_.end(),Later{});
      std::make_heap(small.begin(),small.end(),Later{});
      bool ok=WriteRun([&](auto emit){
        while(!small.empty()){
          if(!emit(small.front()->head())||!Advance(small))return false;
        }
        return true;
      });
      if(!ok)return Output::Failure(ErrorCode::PersistenceError,"query run merge failed");
    }
    if(!WriteRun(produce))return Output::Failure(ErrorCode::PersistenceError,
        "cannot write or read query scratch run");
    return Output::Success(total_written_-before);
  }
 private:
  bool Open(const std::filesystem::path& root){
#ifdef O_TMPFILE
    fd_=::open(root.c_str(),O_TMPFILE|O_RDWR|O_CLOEXEC,0600);
    if(fd_>=0)return true;
#endif
    auto pattern=(root/".query-XXXXXX").string();
    fd_=::mkostemp(pattern.data(),O_CLOEXEC);
    if(fd_<0)return false;
    if(::unlink(pattern.c_str())!=0){::close(fd_);fd_=-1;return false;}
    return true;
  }
  bool Transfer(bool write,DataPoint* data,std::size_t bytes,std::uint64_t offset){
    auto p=reinterpret_cast<char*>(data);
    while(bytes){
      auto n=write ? ::pwrite(fd_,p,bytes,offset) : ::pread(fd_,p,bytes,offset);
      if(n<0&&errno==EINTR)continue;
      if(n<=0)return false;
      p+=n;bytes-=n;offset+=n;
    }
    return true;
  }
  bool ReadPage(Reader& run){
    auto bytes=std::min<std::uint64_t>(run.end-run.offset,sizeof(run.buffer));
    if(!bytes||!Transfer(false,run.buffer.data(),bytes,run.offset))return false;
    run.offset+=bytes;run.pos=0;run.size=bytes/sizeof(DataPoint);
    return true;
  }
  template<class Producer>
  bool WriteRun(Producer produce){
    auto run=std::make_unique<Reader>();
    run->begin=run->offset=tail_;
    std::array<DataPoint,1024> batch;
    std::size_t used=0;
    auto flush=[&](){
      auto bytes=used*sizeof(DataPoint);
      if(!Transfer(true,batch.data(),bytes,tail_))return false;
      tail_+=bytes;total_written_+=bytes;used=0;return true;
    };
    if(!produce([&](const DataPoint& point){
      batch[used++]=point;
      return used<batch.size()||flush();
    })||!flush())return false;
    run->end=tail_;
    if(!ReadPage(*run))return false;
    tail_=(tail_+kPage-1)/kPage*kPage;
    runs_.push_back(std::move(run));
    std::push_heap(runs_.begin(),runs_.end(),Later{});
    return true;
  }
  bool Advance(Heap& heap){
    std::pop_heap(heap.begin(),heap.end(),Later{});
    auto& run=*heap.back();
    if(++run.pos==run.size){
      if(run.offset==run.end){
#if defined(FALLOC_FL_PUNCH_HOLE) && defined(FALLOC_FL_KEEP_SIZE)
        // Runs start on separate pages. Reclaim only this consumed range.
        (void)::fallocate(fd_,FALLOC_FL_PUNCH_HOLE|FALLOC_FL_KEEP_SIZE,
                          run.begin,run.end-run.begin);
#endif
        heap.pop_back();return true;
      }
      if(!ReadPage(run))return false;
    }
    std::push_heap(heap.begin(),heap.end(),Later{});
    return true;
  }
  int fd_=-1;
  std::uint64_t tail_=0,total_written_=0;
  Heap runs_;
};
} // namespace tsdb::internal
