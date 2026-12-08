#pragma once
#include <cstdint>
#include <filesystem>
#include <string>

namespace tsdb::test {
struct FaultResult {
  bool passed=false;
  std::string event,error;
  std::uint64_t seed=0,wal_bytes=0;
  double recovery_ms=0;
  std::size_t visible_points=0;
};
FaultResult RunFaultCase(const std::filesystem::path& root,const std::string& event,
                         std::uint64_t seed);
} // namespace tsdb::test
