#include "phase02_internal.h"
#include "reference_model.h"
#include <atomic>
#include <cstdlib>
#include <iostream>
#include <thread>
using namespace tsdb;
using tsdb::internal::CommitCoordinator;
#define CHECK(x) do { if (!(x)) { std::cerr << __LINE__ << " failed: " #x << '\n'; std::exit(1); } } while (false)
template<class T> void Err(const Result<T>& r, ErrorCode c) { CHECK(!r.ok()); CHECK(r.error().code == c); }
void Same(const CommitCoordinator& c, const ReferenceModel& m) {
  auto actual = c.Snapshot();
  auto expected = m.Scan({1,2,3,4,5,6,7,8,9}, -1000, 10000).value();
  CHECK(actual.size() == expected.size());
  for (std::size_t i=0;i<actual.size();++i) {
    CHECK(actual[i].series_id == expected[i].series_id);
    CHECK(actual[i].timestamp == expected[i].timestamp);
    CHECK(actual[i].value == expected[i].value);
  }
}
int main() {
  CommitCoordinator c(Config{8, 3600000}); ReferenceModel m;
  DataPoint base[]{ {1,10,1}, {2,10,2}, {1,20,3} };
  CHECK(c.Submit(base).value() == m.WriteBatch(base).value()); Same(c,m);
  for (auto batch : {std::vector<DataPoint>{{1,20,4}},
                     std::vector<DataPoint>{{1,21,4},{1,21,5}},
                     std::vector<DataPoint>{{1,22,4},{2,11,5},{1,21,6}},
                     std::vector<DataPoint>{{3,1,4},{1,19,5}},
                     std::vector<DataPoint>{{3,1,4},{1,19,5},{4,1,6}},
                     std::vector<DataPoint>{{1,19,4},{3,1,5}}}) {
    Err(c.Submit(batch), ErrorCode::TimestampNotIncreasing);
    Err(m.WriteBatch(batch), ErrorCode::TimestampNotIncreasing);
    Same(c,m); CHECK(c.version()==m.version()); CHECK(!c.Reserved(1)); CHECK(!c.Latest(3));
  }
  Err(c.Submit({}), ErrorCode::InvalidArgument);
  DataPoint fail[]{ {3,1,1},{1,21,4} };
  Err(c.Submit(fail,true), ErrorCode::PersistenceError);
  CHECK(!c.Reserved(3)); CHECK(!c.Reserved(1)); CHECK(!c.Latest(3)); Same(c,m);
  CHECK(c.Submit(fail).value()==m.WriteBatch(fail).value()); Same(c,m);
  CHECK(c.Expire(21).value()==m.ExpireBefore(21).value());
  CHECK(c.Expire(21).value()==m.ExpireBefore(21).value());
  Err(c.Expire(20),ErrorCode::CutoffRegression);
  DataPoint below[]{ {4,21,1},{5,20,2} };
  Err(c.Submit(below),ErrorCode::BelowExpireCutoff); CHECK(!c.Latest(4));
  DataPoint edge[]{ {4,21,1} };
  CHECK(c.Submit(edge).value()==m.WriteBatch(edge).value());
  // Four writers, disjoint series. The global sequence is checked against versions.
  CommitCoordinator concurrent(Config{});
  std::atomic<int> successes{0}; std::vector<std::thread> writers;
  for (int id=1;id<=4;++id) writers.emplace_back([&,id] {
    for (int t=0;t<200;++t) {
      DataPoint p{static_cast<SeriesId>(id),t,static_cast<double>(id)};
      if (concurrent.Submit(std::span<const DataPoint>(&p,1)).ok()) ++successes;
    }
  });
  for (auto& thread:writers) thread.join();
  CHECK(successes==800); CHECK(concurrent.Snapshot().size()==800);
  for (int id=1;id<=4;++id) CHECK(concurrent.Latest(id)==199);
  ReferenceModel concurrent_model;
  for (int id=1;id<=4;++id) for (int t=0;t<200;++t)
    CHECK(concurrent_model.Put({static_cast<SeriesId>(id),t,static_cast<double>(id)}).ok());
  Same(concurrent,concurrent_model);
  // Single hot series: exactly one of two same-timestamp batches can pass.
  CommitCoordinator hot(Config{}); std::atomic<int> hot_success{0}; writers.clear();
  for (int i=0;i<4;++i) writers.emplace_back([&] {
    DataPoint p{9,1,1}; if (hot.Submit(std::span<const DataPoint>(&p,1)).ok()) ++hot_success;
  });
  for (auto& thread:writers) thread.join();
  CHECK(hot_success==1); CHECK(hot.version()==1); CHECK(hot.Snapshot().size()==1);
  ReferenceModel hot_model; CHECK(hot_model.Put({9,1,1}).ok()); Same(hot,hot_model);
  std::cout << "phase02_validation passed\n";
}
