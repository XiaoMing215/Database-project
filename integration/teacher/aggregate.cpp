#include "adapter.hpp"

#include <new>

namespace teacher_adapter {

class AggregateCursor final : public tsdb::Cursor<tsdb::AggregateResult> {
 public:
  AggregateCursor(std::shared_ptr<NativeEngine> engine,
                  gp7_native::CursorPtr<gp7_native::AggregateResult> cursor)
      : engine_(std::move(engine)), cursor_(std::move(cursor)) {}
  ~AggregateCursor() override { Close(); }

  tsdb::Result<std::optional<tsdb::AggregateResult>> Next() override {
    if (closed_) return tsdb::Result<std::optional<tsdb::AggregateResult>>::Error(
        tsdb::ErrorCode::kClosed, "cursor is closed");
    auto result = cursor_->Next();
    if (!result) return failure<std::optional<tsdb::AggregateResult>>(result.error());
    if (!result.value()) return tsdb::Result<std::optional<tsdb::AggregateResult>>::Ok(std::nullopt);
    const auto& row = *result.value();
    return tsdb::Result<std::optional<tsdb::AggregateResult>>::Ok(
        tsdb::AggregateResult{row.series_id, row.bucket_start, row.bucket_end, row.result});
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
  gp7_native::CursorPtr<gp7_native::AggregateResult> cursor_;
  bool closed_ = false;
};

tsdb::Result<std::unique_ptr<tsdb::Cursor<tsdb::AggregateResult>>> Adapter::Aggregate(
    const std::set<std::uint64_t>& series_ids, std::int64_t start, std::int64_t end,
    std::int64_t window_ms, tsdb::AggregateOp op) {
  gp7_native::AggregateOperation operation;
  switch (op) {
    case tsdb::AggregateOp::kCount: operation = gp7_native::AggregateOperation::Count; break;
    case tsdb::AggregateOp::kSum: operation = gp7_native::AggregateOperation::Sum; break;
    case tsdb::AggregateOp::kMin: operation = gp7_native::AggregateOperation::Min; break;
    case tsdb::AggregateOp::kMax: operation = gp7_native::AggregateOperation::Max; break;
    case tsdb::AggregateOp::kAvg: operation = gp7_native::AggregateOperation::Avg; break;
    default: return tsdb::Result<std::unique_ptr<tsdb::Cursor<tsdb::AggregateResult>>>::Error(
        tsdb::ErrorCode::kInvalidArgument, "unknown aggregate operation");
  }
  try {
    auto engine = acquire();
    if (!engine) return closed_result<std::unique_ptr<tsdb::Cursor<tsdb::AggregateResult>>>();
    std::set<gp7_native::SeriesId> ids(series_ids.begin(), series_ids.end());
    auto result = engine->Aggregate(ids, start, end, window_ms, operation);
    if (!result) return failure<std::unique_ptr<tsdb::Cursor<tsdb::AggregateResult>>>(result.error());
    return tsdb::Result<std::unique_ptr<tsdb::Cursor<tsdb::AggregateResult>>>::Ok(
        std::unique_ptr<tsdb::Cursor<tsdb::AggregateResult>>(
            new AggregateCursor(std::move(engine), std::move(result.value()))));
  } catch (const std::bad_alloc&) {
    return tsdb::Result<std::unique_ptr<tsdb::Cursor<tsdb::AggregateResult>>>::Error(
        tsdb::ErrorCode::kResourceExhausted, "aggregate exhausted memory");
  } catch (const std::exception& error) {
    return tsdb::Result<std::unique_ptr<tsdb::Cursor<tsdb::AggregateResult>>>::Error(
        tsdb::ErrorCode::kInternalError, error.what());
  }
}

}  // namespace teacher_adapter
