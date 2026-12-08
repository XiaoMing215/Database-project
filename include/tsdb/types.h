#pragma once

#include <cstdint>
#include <memory>
#include <optional>
#include <variant>

#include "tsdb/result.h"

namespace tsdb {

using CommitVersion = std::uint64_t;
using SeriesId = std::uint64_t;

struct DataPoint {
  SeriesId series_id;
  std::int64_t timestamp;
  double value;
};

enum class AggregateOperation { Count, Sum, Min, Max, Avg };

struct AggregateResult {
  SeriesId series_id;
  std::int64_t bucket_start;
  std::int64_t bucket_end;
  std::variant<std::uint64_t, double> result;
};

template <typename T>
class Cursor {
 public:
  virtual ~Cursor() = default;
  virtual Result<std::optional<T>> Next() = 0;
  virtual void Close() noexcept = 0;
};

template <typename T>
using CursorPtr = std::unique_ptr<Cursor<T>>;

}  // namespace tsdb
