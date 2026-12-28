#include <filesystem>
#include <iostream>
#include <string>

#include <sys/wait.h>
#include <unistd.h>

namespace fs = std::filesystem;

#define CHECK(expression)                                                      \
  do {                                                                         \
    if (!(expression)) {                                                       \
      std::cerr << __LINE__ << " failed: " #expression << '\n';                \
      return 1;                                                                \
    }                                                                          \
  } while (false)

int main(int argc, char** argv) {
  CHECK(argc == 2);
  const auto root = fs::temp_directory_path() /
                    ("tsdb-course-bench-" + std::to_string(::getpid()));
  fs::remove_all(root);
  fs::remove(root.string() + ".coordinator.lock");

  int output[2];
  CHECK(::pipe(output) == 0);
  const auto child = ::fork();
  CHECK(child >= 0);
  if (child == 0) {
    ::close(output[0]);
    if (::dup2(output[1], STDOUT_FILENO) < 0) ::_exit(89);
    ::close(output[1]);
    const auto path = root.string();
    ::execl(argv[1], argv[1], "--root", path.c_str(), "--series", "100",
            "--batch", "100", "--initial-records", "40000",
            "--append-records", "40000", "--append-seconds", "1",
            "--query-ids", "10", "--points-per-id", "50",
            "--query-repeats", "2", static_cast<char*>(nullptr));
    ::_exit(90);
  }

  ::close(output[1]);
  std::string text;
  char buffer[4096];
  for (;;) {
    const auto count = ::read(output[0], buffer, sizeof(buffer));
    if (count <= 0) break;
    text.append(buffer, static_cast<std::size_t>(count));
  }
  ::close(output[0]);
  int status = 0;
  CHECK(::waitpid(child, &status, 0) == child);
  CHECK(WIFEXITED(status) && WEXITSTATUS(status) == 0);
  CHECK(text.find("\"processes\":4") != std::string::npos);
  CHECK(text.find("\"atomic_unit\":\"barrier_write_batch\"") !=
        std::string::npos);
  CHECK(text.find("\"initial_records\":40000") != std::string::npos);
  CHECK(text.find("\"append_records\":40000") != std::string::npos);
  CHECK(text.find("\"query_points\":500") != std::string::npos);
  CHECK(text.find("\"correctness\":true") != std::string::npos);
  CHECK(text.find("\"scan_wall_ms\":") != std::string::npos);
  CHECK(text.find("\"scan_samples_ms\":[") != std::string::npos);
  CHECK(text.find("\"query_start\":751,\"query_end\":801") != std::string::npos);

  fs::remove_all(root);
  fs::remove(root.string() + ".coordinator.lock");
  std::cout << "course_benchmark_test passed\n";
  return 0;
}
