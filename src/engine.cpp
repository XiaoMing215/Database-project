#include "tsdb/engine.h"
#include "durable.h"
#include "query.h"

#include <cerrno>
#include <charconv>
#include <cstring>
#include <fcntl.h>
#include <fstream>
#include <limits>
#include <string>
#include <string_view>
#include <sys/stat.h>
#include <unistd.h>

namespace tsdb {
Engine::Engine(Config config) : config_(config) {}
Engine::~Engine() = default;
namespace {

std::uint64_t Checksum(std::string_view bytes) noexcept {
  std::uint64_t hash = UINT64_C(14695981039346656037);
  for (unsigned char byte : bytes) {
    hash ^= byte;
    hash *= UINT64_C(1099511628211);
  }
  return hash;
}

std::string MetadataPrefix(const Config& config) {
  return "TSDBMETA " + std::to_string(kMetadataFormatVersion) + " " +
         std::to_string(kHashAlgorithmSplitMix64V1) + " " +
         std::to_string(config.shard_count) + " " + std::to_string(config.window_ms) + " ";
}

std::string EncodeMetadata(const Config& config) {
  auto prefix = MetadataPrefix(config);
  return prefix + std::to_string(Checksum(prefix)) + "\n";
}

template <typename T>
bool ParseUnsigned(std::string_view input, T& value) {
  auto result = std::from_chars(input.data(), input.data() + input.size(), value);
  return result.ec == std::errc{} && result.ptr == input.data() + input.size();
}

Result<Config> DecodeMetadata(const std::string& bytes) {
  if (bytes.size() > 256 || bytes.empty() || bytes.back() != '\n') {
    return Result<Config>::Failure(ErrorCode::CorruptMetadata, "invalid META length or terminator");
  }
  std::string_view view(bytes);
  view.remove_suffix(1);
  std::string_view fields[6];
  for (auto& field : fields) {
    auto separator = view.find(' ');
    if (separator == std::string_view::npos) {
      field = view;
      view = {};
    } else {
      field = view.substr(0, separator);
      view.remove_prefix(separator + 1);
    }
    if (field.empty()) {
      return Result<Config>::Failure(ErrorCode::CorruptMetadata, "empty META field");
    }
  }
  if (!view.empty() || fields[0] != "TSDBMETA") {
    return Result<Config>::Failure(ErrorCode::CorruptMetadata, "invalid META magic or fields");
  }
  std::uint32_t format = 0, algorithm = 0, shards = 0;
  std::int64_t window = 0;
  std::uint64_t checksum = 0;
  const auto signed_window = std::from_chars(fields[4].data(), fields[4].data() + fields[4].size(), window);
  if (!ParseUnsigned(fields[1], format) || !ParseUnsigned(fields[2], algorithm) ||
      !ParseUnsigned(fields[3], shards) || !ParseUnsigned(fields[5], checksum) ||
      signed_window.ec != std::errc{} || signed_window.ptr != fields[4].data() + fields[4].size()) {
    return Result<Config>::Failure(ErrorCode::CorruptMetadata, "invalid META number");
  }
  if (format != kMetadataFormatVersion || algorithm != kHashAlgorithmSplitMix64V1) {
    return Result<Config>::Failure(ErrorCode::CorruptMetadata, "unsupported META format or hash algorithm");
  }
  Config config{shards, window};
  if (!ValidateConfig(config).ok() || EncodeMetadata(config) != bytes) {
    return Result<Config>::Failure(ErrorCode::CorruptMetadata, "META checksum or configuration invalid");
  }
  return Result<Config>::Success(config);
}

Result<Config> ReadMetadata(const std::filesystem::path& path) {
  std::error_code error;
  auto length = std::filesystem::file_size(path, error);
  if (error) {
    return Result<Config>::Failure(ErrorCode::PersistenceError, "cannot stat META: " + error.message());
  }
  if (length > 256) {
    return Result<Config>::Failure(ErrorCode::CorruptMetadata, "META is too large");
  }
  std::ifstream file(path, std::ios::binary);
  if (!file) {
    return Result<Config>::Failure(ErrorCode::PersistenceError, "cannot read META");
  }
  std::string bytes((std::istreambuf_iterator<char>(file)), std::istreambuf_iterator<char>());
  if (file.bad()) {
    return Result<Config>::Failure(ErrorCode::PersistenceError, "META read failed");
  }
  return DecodeMetadata(bytes);
}

Result<Config> WriteMetadata(const std::filesystem::path& directory, Config config) {
  const auto temporary = directory / "META.tmp";
  const auto metadata = directory / "META";
  const auto bytes = EncodeMetadata(config);
  int fd = ::open(temporary.c_str(), O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0644);
  if (fd < 0) {
    return Result<Config>::Failure(ErrorCode::PersistenceError, "cannot create META.tmp: " + std::string(std::strerror(errno)));
  }
  std::size_t offset = 0;
  while (offset < bytes.size()) {
    auto written = ::write(fd, bytes.data() + offset, bytes.size() - offset);
    if (written < 0 && errno == EINTR) continue;
    if (written <= 0) break;
    offset += static_cast<std::size_t>(written);
  }
  bool success = offset == bytes.size() && ::fsync(fd) == 0;
  if (::close(fd) != 0) success = false;
  if (!success) {
    ::unlink(temporary.c_str());
    return Result<Config>::Failure(ErrorCode::PersistenceError, "META write or sync failed");
  }
  // link() installs META only if absent; a concurrent creator cannot replace it.
  if (::link(temporary.c_str(), metadata.c_str()) != 0) {
    ::unlink(temporary.c_str());
    return Result<Config>::Failure(ErrorCode::PersistenceError, "META publish failed");
  }
  if (::unlink(temporary.c_str()) != 0) {
    return Result<Config>::Failure(ErrorCode::PersistenceError, "META temporary cleanup failed");
  }
  int directory_fd = ::open(directory.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
  if (directory_fd < 0) {
    return Result<Config>::Failure(ErrorCode::PersistenceError, "cannot open database directory for sync");
  }
  success = ::fsync(directory_fd) == 0;
  if (::close(directory_fd) != 0) success = false;
  if (!success) {
    return Result<Config>::Failure(ErrorCode::PersistenceError, "database directory sync failed");
  }
  return Result<Config>::Success(config);
}

}  // namespace

Result<std::unique_ptr<Engine>> Engine::Open(const std::filesystem::path& directory, Config config) {
  auto checked = ValidateConfig(config);
  if (!checked) return Result<std::unique_ptr<Engine>>::Failure(checked.error().code, checked.error().message);
  if (directory.empty()) {
    return Result<std::unique_ptr<Engine>>::Failure(ErrorCode::InvalidArgument, "database path is empty");
  }
  std::error_code error;
  bool exists = std::filesystem::exists(directory, error);
  if (error) {
    return Result<std::unique_ptr<Engine>>::Failure(ErrorCode::PersistenceError, error.message());
  }
  if (!exists) {
    if (!std::filesystem::create_directories(directory, error) || error) {
      return Result<std::unique_ptr<Engine>>::Failure(ErrorCode::PersistenceError, "cannot create database directory: " + error.message());
    }
  }
  if (!std::filesystem::is_directory(directory, error) || error) {
    return Result<std::unique_ptr<Engine>>::Failure(ErrorCode::PersistenceError, "database path is not a directory");
  }
  auto metadata = directory / "META";
  bool has_metadata = std::filesystem::exists(metadata, error);
  if (error) {
    return Result<std::unique_ptr<Engine>>::Failure(ErrorCode::PersistenceError, error.message());
  }
  Result<Config> stored = Result<Config>::Failure(ErrorCode::CorruptMetadata, "META missing");
  if (has_metadata) {
    stored = ReadMetadata(metadata);
  } else {
    bool empty = std::filesystem::is_empty(directory, error);
    if (error) {
      return Result<std::unique_ptr<Engine>>::Failure(ErrorCode::PersistenceError, error.message());
    }
    if (!empty) {
      return Result<std::unique_ptr<Engine>>::Failure(ErrorCode::CorruptMetadata, "database directory has data but no META");
    }
    stored = WriteMetadata(directory, config);
  }
  if (!stored) {
    return Result<std::unique_ptr<Engine>>::Failure(stored.error().code, stored.error().message);
  }
  if (stored.value().shard_count != config.shard_count || stored.value().window_ms != config.window_ms) {
    return Result<std::unique_ptr<Engine>>::Failure(ErrorCode::ConfigurationMismatch, "database configuration differs from META");
  }
  auto engine = std::unique_ptr<Engine>(new Engine(config));
  auto durable = DurableState::Open(directory, config);
  if (!durable) return Result<std::unique_ptr<Engine>>::Failure(durable.error().code, durable.error().message);
  engine->durable_ = std::move(durable.value());
  return Result<std::unique_ptr<Engine>>::Success(std::move(engine));
}

Result<CommitVersion> Engine::Put(DataPoint point) {
  return WriteBatch(std::span<const DataPoint>(&point, 1));
}

Result<CommitVersion> Engine::WriteBatch(std::span<const DataPoint> points) {
  if (points.empty()) {
    return Result<CommitVersion>::Failure(ErrorCode::InvalidArgument, "batch must contain at least one point");
  }
  try {
    return durable_->Write(points);
  } catch (const std::bad_alloc&) {
    return Result<CommitVersion>::Failure(ErrorCode::PersistenceError, "write allocation failed before commit");
  }
}

Result<CommitVersion> Engine::WriteOwnedBatch(std::vector<DataPoint> points) {
  if(points.empty())return Result<CommitVersion>::Failure(ErrorCode::InvalidArgument,"empty batch");
  const std::span<const DataPoint> view(points);
  return durable_->Write(view,std::move(points));
}

Result<CursorPtr<DataPoint>> Engine::Scan(const std::set<SeriesId>& ids, std::int64_t start, std::int64_t end) {
  if (start > end) {
    return Result<CursorPtr<DataPoint>>::Failure(ErrorCode::InvalidArgument, "start exceeds end");
  }
  auto view=durable_->Capture(ids,start,end);
  if(!view)return Result<CursorPtr<DataPoint>>::Failure(view.error().code,view.error().message);
  return internal::MakeScanCursor(std::move(view.value()),start,end);
}

Result<CursorPtr<AggregateResult>> Engine::Aggregate(const std::set<SeriesId>& ids,
                                                     std::int64_t start, std::int64_t end,
                                                     std::int64_t window_ms,
                                                     AggregateOperation operation) {
  if (start > end || window_ms <= 0 || operation < AggregateOperation::Count ||
      operation > AggregateOperation::Avg) {
    return Result<CursorPtr<AggregateResult>>::Failure(ErrorCode::InvalidArgument, "invalid aggregate range, window or operation");
  }
  auto view=durable_->Capture(ids,start,end);
  if(!view)return Result<CursorPtr<AggregateResult>>::Failure(view.error().code,view.error().message);
  return internal::MakeAggregateCursor(
      std::move(view.value()),start,end,window_ms,operation);
}

Result<CommitVersion> Engine::ExpireBefore(std::int64_t cutoff) {
  return durable_->Expire(cutoff);
}
Result<CommitVersion> Engine::Flush() { return durable_->Flush(); }
Result<CommitVersion> Engine::Compact() { return durable_->Compact(); }
EngineMetrics Engine::GetMetrics() const { return durable_->SnapshotMetrics(); }

}  // namespace tsdb
