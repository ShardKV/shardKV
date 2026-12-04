# Makefile
#
#   make            release build (-O2) of every binary into build/
#   make debug      AddressSanitizer build into build-debug/ (use while developing)
#   make tsan       ThreadSanitizer build into build-tsan/ (needs libtsan, not installed on Khoury)
#   make test       build and run all unit tests
#   make clean


CXX      ?= g++
STD      ?= c++17
OPT      ?= -O2
SAN      ?=
CXXFLAGS := $(OPT) $(SAN) -std=$(STD) -Wall -Wextra -pthread -Isrc -MMD -MP
LDFLAGS  := -pthread $(SAN)
BUILD    ?= build

# Library code shared by every binary. Add new .cpp files here as they are created.
LIB_SRCS := \
  src/common/types.cpp \
  src/common/codec.cpp \
  src/common/messages.cpp \
  src/common/config.cpp \
  src/common/log.cpp \
  src/transport/fault.cpp \
  src/transport/rpc_client.cpp \
  src/transport/rpc_server.cpp \
  src/coordinator/coordinator.cpp \
  src/kv/kvstore.cpp \
  src/storage/file_storage.cpp \
  src/server/chain_node.cpp \
  src/kv/dedup.cpp \
  src/client/kvclient.cpp \
  src/server/commit_waiters.cpp

TEST_SRCS := $(wildcard tests/test_*.cpp)

LIB_OBJS  := $(LIB_SRCS:%.cpp=$(BUILD)/%.o)
TEST_OBJS := $(TEST_SRCS:%.cpp=$(BUILD)/%.o)

BINS := $(BUILD)/server $(BUILD)/coordinator $(BUILD)/echo_client $(BUILD)/unit_tests $(BUILD)/kvcli $(BUILD)/t1_check $(BUILD)/kvctl $(BUILD)/kvbench $(BUILD)/t3_check $(BUILD)/t6_check

.PHONY: all debug tsan test clean
all: $(BINS)

# Debug build goes to a separate directory so it never mixes with release objects.
debug:
	$(MAKE) BUILD=build-debug OPT="-O0 -g -fno-omit-frame-pointer" SAN="-fsanitize=address" all

# ThreadSanitizer build: finds data races. 
tsan:
	$(MAKE) BUILD=build-tsan OPT="-O1 -g" SAN="-fsanitize=thread" all

$(BUILD)/libshardkv.a: $(LIB_OBJS)
	rm -f $@ && ar rcs $@ $^

$(BUILD)/server: $(BUILD)/src/server/main.o $(BUILD)/libshardkv.a
	$(CXX) -o $@ $^ $(LDFLAGS)

$(BUILD)/coordinator: $(BUILD)/src/coordinator/main.o $(BUILD)/libshardkv.a
	$(CXX) -o $@ $^ $(LDFLAGS)

$(BUILD)/echo_client: $(BUILD)/tools/echo_client.o $(BUILD)/libshardkv.a
	$(CXX) -o $@ $^ $(LDFLAGS)

$(BUILD)/unit_tests: $(TEST_OBJS) $(BUILD)/libshardkv.a
	$(CXX) -o $@ $^ $(LDFLAGS)

$(BUILD)/%.o: %.cpp
	@mkdir -p $(dir $@)
	$(CXX) $(CXXFLAGS) -c $< -o $@

test: $(BUILD)/unit_tests
	./$(BUILD)/unit_tests

clean:
	rm -rf build build-debug build-tsan

-include $(LIB_OBJS:.o=.d) $(TEST_OBJS:.o=.d)

$(BUILD)/kvcli: $(BUILD)/tools/kvcli.o $(BUILD)/libshardkv.a
	$(CXX) -o $@ $^ $(LDFLAGS)

$(BUILD)/t1_check: $(BUILD)/tools/t1_check.o $(BUILD)/libshardkv.a
	$(CXX) -o $@ $^ $(LDFLAGS)

$(BUILD)/kvctl: $(BUILD)/tools/kvctl.o $(BUILD)/libshardkv.a
	$(CXX) -o $@ $^ $(LDFLAGS)

$(BUILD)/kvbench: $(BUILD)/tools/kvbench.o $(BUILD)/libshardkv.a
	$(CXX) -o $@ $^ $(LDFLAGS)

$(BUILD)/t3_check: $(BUILD)/tools/t3_check.o $(BUILD)/libshardkv.a
	$(CXX) -o $@ $^ $(LDFLAGS)

$(BUILD)/t6_check: $(BUILD)/tools/t6_check.o $(BUILD)/libshardkv.a
	$(CXX) -o $@ $^ $(LDFLAGS)
