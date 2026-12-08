#pragma once
#include <cstddef>
#include <cstdint>
#include <random>
#include <vector>
#include <tsdb/types.h>

namespace tsdb::bench {
enum class Distribution { Uniform, HotOne, HotOnePercent, HotTenPercent };
enum class InvalidKind { Duplicate, Reverse, BelowCutoff };
class Workload {
 public:
  Workload(std::uint64_t seed,std::size_t series_count,std::size_t writers,
           std::size_t writer,Distribution distribution);
  std::vector<DataPoint> Next(std::size_t count);
  std::vector<DataPoint> Invalid(std::size_t count,std::size_t position,
                                 InvalidKind kind,std::int64_t cutoff);
  const std::vector<std::uint64_t>& Counts() const noexcept {return counts_;}
  void RestoreCounts(std::vector<std::uint64_t> counts);
  SeriesId SeriesAt(std::size_t local) const noexcept;
  std::size_t LocalSeries() const noexcept {return counts_.size();}
 private:
  std::mt19937_64 rng_;
  std::size_t writers_,writer_;
  Distribution distribution_;
  std::vector<std::uint64_t> counts_;
};
} // namespace tsdb::bench
