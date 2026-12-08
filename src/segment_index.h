#pragma once
#include <filesystem>
#include <memory>
#include <set>
#include <vector>
#include "segment.h"

namespace tsdb::internal {
struct BlockRef {
  std::uint64_t offset,count;
  std::int64_t first,last;
  double sum,min,max;
};
class SegmentFile {
 public:
  explicit SegmentFile(std::filesystem::path path);
  ~SegmentFile();
  SegmentFile(const SegmentFile&)=delete;
  SegmentFile& operator=(const SegmentFile&)=delete;
  bool valid() const noexcept {return valid_;}
  const std::filesystem::path& path() const noexcept {return path_;}
  Result<std::vector<DataPoint>> ReadBlock(SeriesId id,const BlockRef& block) const;
 private:
  std::filesystem::path path_;
  bool valid_=false;
};
struct SegmentSeries {
  SeriesId id;
  std::shared_ptr<SegmentFile> file;
  std::vector<BlockRef> blocks;
};
std::uint64_t ReadBlocks() noexcept;
Result<std::vector<SegmentSeries>> LocateSegmentSeries(const std::filesystem::path& root,
    const SegmentInfo& info,const std::set<SeriesId>& ids,std::int64_t start,std::int64_t end,
    std::uint64_t metadata_limit=UINT64_MAX);
} // namespace tsdb::internal
