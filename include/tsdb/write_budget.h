#pragma once
#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
namespace tsdb::internal {
class WriteBudget {
  struct State { explicit State(std::uint64_t n):limit(n){} std::mutex mutex; std::condition_variable cv; const std::uint64_t limit; std::uint64_t used=0,peak=0; bool closed=false; };
 public:
  class Lease {
   public:
    Lease()=default; Lease(const Lease&)=delete; Lease& operator=(const Lease&)=delete;
    Lease(Lease&& o) noexcept:state_(std::move(o.state_)),bytes_(o.bytes_){o.bytes_=0;}
    Lease& operator=(Lease&& o) noexcept{if(this!=&o){Release();state_=std::move(o.state_);bytes_=o.bytes_;o.bytes_=0;}return *this;}
    ~Lease(){Release();}
   private:
    friend class WriteBudget; Lease(std::shared_ptr<State> s,std::uint64_t n):state_(std::move(s)),bytes_(n){}
    void Release() noexcept{if(!state_||bytes_==0)return;{std::lock_guard lock(state_->mutex);state_->used-=bytes_;}state_->cv.notify_all();bytes_=0;state_.reset();}
    std::shared_ptr<State> state_; std::uint64_t bytes_=0;
  };
  explicit WriteBudget(std::uint64_t n):state_(std::make_shared<State>(n)){}
  WriteBudget(const WriteBudget&)=delete; WriteBudget& operator=(const WriteBudget&)=delete;
  std::optional<Lease> Acquire(std::size_t count,std::size_t size) const{return AcquireFor(count,size,std::chrono::steady_clock::duration::max());}
  std::optional<Lease> AcquireFor(std::size_t count,std::size_t size,std::chrono::steady_clock::duration wait) const{
    if(size==0||count>state_->limit/size)return std::nullopt; const auto bytes=static_cast<std::uint64_t>(count)*size;
    std::unique_lock lock(state_->mutex); auto ready=[&]{return state_->closed||bytes<=state_->limit-state_->used;};
    if(wait==std::chrono::steady_clock::duration::max())state_->cv.wait(lock,ready);else if(!state_->cv.wait_for(lock,wait,ready))return std::nullopt;
    if(state_->closed)return std::nullopt; state_->used+=bytes;state_->peak=std::max(state_->peak,state_->used);return Lease(state_,bytes);
  }
  void Close() noexcept{{std::lock_guard lock(state_->mutex);state_->closed=true;}state_->cv.notify_all();}
  std::uint64_t limit_bytes() const noexcept{return state_->limit;}
  std::uint64_t used_bytes() const noexcept{std::lock_guard lock(state_->mutex);return state_->used;}
  std::uint64_t peak_bytes() const noexcept{std::lock_guard lock(state_->mutex);return state_->peak;}
 private: std::shared_ptr<State> state_;
};
}
