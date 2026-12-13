#include "adapter.hpp"

namespace teacher_adapter {

class ScanCursor final : public tsdb::Cursor<tsdb::DataPoint> {
 public:
  ScanCursor(std::shared_ptr<NativeEngine> engine,
             gp7_native::CursorPtr<gp7_native::DataPoint> cursor)
      : engine_(std::move(engine)), cursor_(std::move(cursor)) {}
  ~ScanCursor() override { Close(); }

  tsdb::Result<std::optional<tsdb::DataPoint>> Next() override {
    if (closed_) return tsdb::Result<std::optional<tsdb::DataPoint>>::Error(
        tsdb::ErrorCode::kClosed, "cursor is closed");
    auto result = cursor_->Next();
    if (!result) return failure<std::optional<tsdb::DataPoint>>(result.error());
    if (!result.value()) return tsdb::Result<std::optional<tsdb::DataPoint>>::Ok(std::nullopt);
    const auto& point = *result.value();
    return tsdb::Result<std::optional<tsdb::DataPoint>>::Ok(
        tsdb::DataPoint{point.series_id, point.timestamp, point.value});
  }

  void Close() noexcept override {
    if (closed_) return;
    closed_ = true;
    if (cursor_) cursor_->Close();
    cursor_.reset();
    engine_.reset();
  }

 private:
  std::shared_ptr<NativeEngine> engine_;
  gp7_native::CursorPtr<gp7_native::DataPoint> cursor_;
  bool closed_ = false;
};

tsdb::Result<std::unique_ptr<tsdb::Cursor<tsdb::DataPoint>>> Adapter::Scan(
    const std::set<std::uint64_t>& series_ids, std::int64_t start, std::int64_t end) {
  try {
    auto engine = acquire();
    if (!engine) return closed_result<std::unique_ptr<tsdb::Cursor<tsdb::DataPoint>>>();
    std::set<gp7_native::SeriesId> ids(series_ids.begin(), series_ids.end());
    auto result = engine->Scan(ids, start, end);
    if (!result) return failure<std::unique_ptr<tsdb::Cursor<tsdb::DataPoint>>>(result.error());
    return tsdb::Result<std::unique_ptr<tsdb::Cursor<tsdb::DataPoint>>>::Ok(
        std::unique_ptr<tsdb::Cursor<tsdb::DataPoint>>(
            new ScanCursor(std::move(engine), std::move(result.value()))));
  } catch (const std::bad_alloc&) {
    return tsdb::Result<std::unique_ptr<tsdb::Cursor<tsdb::DataPoint>>>::Error(
        tsdb::ErrorCode::kResourceExhausted, "scan exhausted memory");
  } catch (const std::exception& error) {
    return tsdb::Result<std::unique_ptr<tsdb::Cursor<tsdb::DataPoint>>>::Error(
        tsdb::ErrorCode::kInternalError, error.what());
  }
}

}  // namespace teacher_adapter

