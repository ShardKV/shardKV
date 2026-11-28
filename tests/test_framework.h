#pragma once
#include <functional>
#include <iostream>
#include <string>
#include <vector>

struct TestCase { std::string name; std::function<void()> fn; };
inline std::vector<TestCase>& allTests() { static std::vector<TestCase> v; return v; }
struct TestRegistrar {
  TestRegistrar(const std::string& n, std::function<void()> f) { allTests().push_back({n, f}); }
};
struct TestFailure { std::string msg; };

#define TEST(name) \
  static void name(); \
  static TestRegistrar reg_##name(#name, name); \
  static void name()

#define CHECK(cond) \
  do { if (!(cond)) throw TestFailure{std::string(__FILE__) + ":" + std::to_string(__LINE__) + ": CHECK(" #cond ") failed"}; } while (0)

#define CHECK_EQ(a, b) \
  do { if (!((a) == (b))) throw TestFailure{std::string(__FILE__) + ":" + std::to_string(__LINE__) + ": CHECK_EQ(" #a ", " #b ") failed"}; } while (0)

#define CHECK_THROWS(expr) \
  do { bool threw_ = false; try { expr; } catch (...) { threw_ = true; } \
       if (!threw_) throw TestFailure{std::string(__FILE__) + ":" + std::to_string(__LINE__) + ": expected exception from " #expr}; } while (0)
