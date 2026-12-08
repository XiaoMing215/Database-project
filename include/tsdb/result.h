#pragma once

#include <string>
#include <utility>
#include <variant>

namespace tsdb {

enum class ErrorCode {
  InvalidArgument,
  TimestampNotIncreasing,
  BelowExpireCutoff,
  CutoffRegression,
  ResourceExhausted,
  PersistenceError,
  CorruptMetadata,
  ConfigurationMismatch,
  CorruptLog,
  OutcomeUnknown,
  Fatal,
  NotImplemented,
};

struct Error {
  ErrorCode code;
  std::string message;
};

template <typename T>
class Result {
 public:
  static Result Success(T value) { return Result(std::in_place_index<0>, std::move(value)); }
  static Result Failure(ErrorCode code, std::string message) {
    return Result(std::in_place_index<1>, Error{code, std::move(message)});
  }

  bool ok() const noexcept { return value_.index() == 0; }
  explicit operator bool() const noexcept { return ok(); }
  T& value() & { return std::get<0>(value_); }
  const T& value() const& { return std::get<0>(value_); }
  T&& value() && { return std::get<0>(std::move(value_)); }
  const Error& error() const { return std::get<1>(value_); }

 private:
  template <typename... Args>
  Result(std::in_place_index_t<0> tag, Args&&... args)
      : value_(tag, std::forward<Args>(args)...) {}
  Result(std::in_place_index_t<1> tag, Error error) : value_(tag, std::move(error)) {}
  std::variant<T, Error> value_;
};

}  // namespace tsdb
