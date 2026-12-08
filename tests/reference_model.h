#pragma once

#include <limits>
#include <map>
#include <set>
#include <span>
#include <vector>

#include "tsdb/types.h"

// Test oracle only. It uses a simple complete copy and STL containers, independent
// of the engine's future shard, WAL, and streaming algorithms.
class ReferenceModel {
 public:
  tsdb::Result<tsdb::CommitVersion> Put(tsdb::DataPoint point);
  tsdb::Result<tsdb::CommitVersion> WriteBatch(std::span<const tsdb::DataPoint> points);
  tsdb::Result<tsdb::CommitVersion> ExpireBefore(std::int64_t cutoff);
  tsdb::Result<std::vector<tsdb::DataPoint>> Scan(const std::set<tsdb::SeriesId>& ids,
                                                   std::int64_t start, std::int64_t end) const;
  tsdb::Result<std::vector<tsdb::AggregateResult>> Aggregate(
      const std::set<tsdb::SeriesId>& ids, std::int64_t start, std::int64_t end,
      std::int64_t window_ms, tsdb::AggregateOperation operation) const;

  std::int64_t cutoff() const noexcept { return cutoff_; }
  tsdb::CommitVersion version() const noexcept { return version_; }
  tsdb::CommitVersion cutoff_version() const noexcept { return cutoff_version_; }

 private:
  std::map<tsdb::SeriesId, std::vector<tsdb::DataPoint>> series_;
  std::int64_t cutoff_ = std::numeric_limits<std::int64_t>::min();
  tsdb::CommitVersion version_ = 0;
  tsdb::CommitVersion cutoff_version_ = 0;
};
