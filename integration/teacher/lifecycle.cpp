#include "adapter.hpp"

#include <filesystem>
#include <new>

namespace teacher_adapter {

std::shared_ptr<NativeEngine> Adapter::acquire() const noexcept {
  std::lock_guard lock(mutex_);
  return engine_;
}

bool Adapter::writes_stopped() const noexcept {
  std::lock_guard lock(mutex_);
  return writes_stopped_;
}

void Adapter::stop_writes() noexcept {
  std::lock_guard lock(mutex_);
  writes_stopped_ = true;
}

tsdb::Status Adapter::Close() {
  std::shared_ptr<NativeEngine> old;
  {
    std::lock_guard lock(mutex_);
    if (closed_) return tsdb::Status::Ok();
    closed_ = true;
    old = std::move(engine_);
  }
  old.reset();
  return tsdb::Status::Ok();
}

}  // namespace teacher_adapter

namespace tsdb {

Result<std::unique_ptr<Engine>> OpenEngine(const EngineOptions& options) {
  if (options.data_dir.empty()) {
    return Result<std::unique_ptr<Engine>>::Error(ErrorCode::kInvalidArgument,
                                                   "data_dir is empty");
  }
  try {
    auto config = teacher_adapter::make_config(options);
    auto opened = teacher_adapter::NativeEngine::Open(options.data_dir, config);
    if (!opened) {
      return teacher_adapter::failure<std::unique_ptr<Engine>>(opened.error());
    }
    auto native = std::shared_ptr<teacher_adapter::NativeEngine>(std::move(opened.value()));
    return Result<std::unique_ptr<Engine>>::Ok(
        std::unique_ptr<Engine>(new teacher_adapter::Adapter(std::move(native))));
  } catch (const std::bad_alloc&) {
    return Result<std::unique_ptr<Engine>>::Error(ErrorCode::kResourceExhausted,
                                                   "opening engine exhausted memory");
  } catch (const std::invalid_argument& error) {
    return Result<std::unique_ptr<Engine>>::Error(ErrorCode::kInvalidArgument, error.what());
  } catch (const std::exception& error) {
    return Result<std::unique_ptr<Engine>>::Error(ErrorCode::kInternalError, error.what());
  }
}

}  // namespace tsdb

