#pragma once
#include <tsdb/engine.h>
#include <algorithm>
#include <iostream>

namespace tsdb::bench {
// Only for quiescent validation. Never split a measured query.
// Retry only an open failure, before any record in that interval was consumed.
template<class Visit>
bool CheckAll(Engine& db, const std::set<SeriesId>& ids, Visit visit) {
  std::int64_t begin=0, end=INT64_MAX;
  while (begin<INT64_MAX) {
    auto scan=db.Scan(ids,begin,end);
    if (!scan) {
      if (scan.error().code!=ErrorCode::ResourceExhausted || end-begin<=1) {
        std::cerr<<"validation scan: "<<scan.error().message<<'\n';
        return false;
      }
      auto step=std::min<std::int64_t>(1000,(end-begin)/2);
      end=begin+step;
      continue;
    }
    for (;;) {
      auto next=scan.value()->Next();
      if (!next) { std::cerr<<next.error().message<<'\n'; return false; }
      if (!next.value()) break;
      const auto& p=*next.value();
      if (p.timestamp<begin || p.timestamp>=end || !visit(p)) return false;
    }
    scan.value()->Close();
    auto step=end-begin;
    begin=end;
    end=step>=(INT64_MAX-begin)/2 ? INT64_MAX : begin+step*2;
  }
  return true;
}
} // namespace tsdb::bench
