#include "test_framework.h"

int main(int argc, char** argv) {
  std::string filter = argc > 1 ? argv[1] : "";
  int passed = 0, failed = 0;
  for (auto& t : allTests()) {
    if (!filter.empty() && t.name.find(filter) == std::string::npos) continue;
    try {
      t.fn();
      std::cout << "  PASS  " << t.name << "\n";
      passed++;
    } catch (const TestFailure& f) {
      std::cout << "  FAIL  " << t.name << "\n        " << f.msg << "\n";
      failed++;
    } catch (const std::exception& e) {
      std::cout << "  FAIL  " << t.name << "\n        exception: " << e.what() << "\n";
      failed++;
    }
  }
  std::cout << passed << " passed, " << failed << " failed\n";
  return failed == 0 ? 0 : 1;
}