#pragma once
#include <array>
#include <functional>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <span>
#include <unordered_map>
#include <vector>
#include "tsdb/config.h"
#include "tsdb/types.h"

namespace tsdb::internal {
inline constexpr std::size_t kMemBlockPoints = 16;
struct StoredPoint { DataPoint point; CommitVersion version; };
struct SeriesView {
  SeriesId id;
  std::vector<std::shared_ptr<const std::array<StoredPoint,kMemBlockPoints>>> blocks;
  std::size_t size;
};
// Volatile Phase 2 test entry point. The public Engine must not report success
// before Phase 3 supplies durable PREPARE and COMMIT records.
class CommitCoordinator {
 public:
  explicit CommitCoordinator(Config config);
  Result<CommitVersion> Submit(std::span<const DataPoint> points, bool fail_after_reserve = false);
  Result<CommitVersion> Validate(std::span<const DataPoint> points) const;
  Result<CommitVersion> ReserveCapacity(std::span<const DataPoint> points);
  Result<CommitVersion> ValidateAndReserve(std::span<const DataPoint> points,
                                           std::uint64_t hard_bytes);
  void ReleaseReservations(std::span<const DataPoint> points) noexcept;
  CommitVersion ApplyPrepared(std::span<const DataPoint> points, CommitVersion version) noexcept;
  Result<CommitVersion> Expire(std::int64_t cutoff);
  std::vector<DataPoint> Snapshot() const;
  std::optional<std::int64_t> Latest(SeriesId id) const;
  std::optional<std::int64_t> Reserved(SeriesId id) const;
  CommitVersion version() const;
  std::vector<SeriesView> Capture(const std::set<SeriesId>& ids,
      std::int64_t start=INT64_MIN,std::int64_t end=INT64_MAX) const;
  std::vector<SeriesView> CaptureAll() const;
  void RestoreLast(SeriesId id, std::int64_t timestamp);
  void RestoreVersion(CommitVersion version);
  void ApplyExpire(std::int64_t cutoff, CommitVersion version) noexcept;
  std::int64_t cutoff() const;
  CommitVersion cutoff_version() const;
  std::vector<std::pair<SeriesId,std::int64_t>> LastTimestamps() const;
  std::uint64_t ActiveBlockBytes() const;
  std::uint64_t ProjectedBlockBytes(std::span<const DataPoint> points) const;
  void ClearThrough(CommitVersion version);
  Result<std::function<void()>> PrepareClearThrough(CommitVersion version);
 private:
  struct SeriesBuffer {
    std::vector<std::shared_ptr<std::array<StoredPoint, kMemBlockPoints>>> blocks;
    std::size_t size = 0;
    std::optional<std::int64_t> committed_last_timestamp;
    std::optional<std::int64_t> reserved_last_timestamp;
    std::size_t reserved_point_count = 0;
    void Append(const DataPoint& point, CommitVersion version);
    void ReserveMore(std::size_t count);
  };
  struct Shard { std::unordered_map<SeriesId, SeriesBuffer> series; };
  SeriesBuffer* Find(SeriesId id);
  const SeriesBuffer* Find(SeriesId id) const;
  Config config_;
  std::vector<Shard> shards_;
  mutable std::mutex mutex_;
  CommitVersion version_ = 0;
  std::int64_t cutoff_ = std::numeric_limits<std::int64_t>::min();
  CommitVersion cutoff_version_ = 0;
  std::uint64_t active_block_bytes_ = 0;
};
}  // namespace tsdb::internal
