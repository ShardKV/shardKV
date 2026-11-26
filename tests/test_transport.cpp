#include <atomic>
#include <chrono>
#include <thread>
#include <vector>

#include "common/messages.h"
#include "test_framework.h"
#include "transport/fault.h"
#include "transport/rpc_client.h"
#include "transport/rpc_server.h"

using namespace shardkv;

static void addEcho(RpcServer& s, int id) {
  s.handle<EchoReq, EchoResp>([id](const EchoReq& r) { EchoResp o; o.nodeId = id; o.text = r.text; return o; });
}

TEST(transport_echo) {
  RpcServer srv(0, 4);
  addEcho(srv, 7);
  srv.start();
  RpcClient rpc;
  NodeAddr a{7, "127.0.0.1", srv.port()};
  for (int i = 0; i < 50; i++) {
    EchoReq q; q.text = "m" + std::to_string(i);
    EchoResp p;
    CHECK(rpc.call(a, q, p, 1000));
    CHECK_EQ(p.text, q.text);
    CHECK_EQ(p.nodeId, 7);
  }
  srv.stop();
}

TEST(transport_concurrent_clients) {
  RpcServer srv(0, 8);
  addEcho(srv, 1);
  srv.start();
  NodeAddr a{1, "127.0.0.1", srv.port()};
  std::atomic<int> ok{0};
  std::vector<std::thread> ts;
  for (int t = 0; t < 32; t++) {
    ts.emplace_back([&, t] {
      RpcClient rpc;
      for (int i = 0; i < 100; i++) {
        EchoReq q; q.text = std::to_string(t) + ":" + std::to_string(i);
        EchoResp p;
        if (rpc.call(a, q, p, 2000) && p.text == q.text) ok++;
      }
    });
  }
  for (auto& th : ts) th.join();
  CHECK_EQ(ok.load(), 3200);
  srv.stop();
}

TEST(transport_unreachable_fails_fast) {
  RpcClient rpc;
  NodeAddr a{9, "127.0.0.1", 1};
  EchoResp p;
  auto t0 = std::chrono::steady_clock::now();
  CHECK(!rpc.call(a, EchoReq{}, p, 300));
  CHECK(std::chrono::steady_clock::now() - t0 < std::chrono::milliseconds(1000));
}

TEST(transport_timeout_on_slow_handler) {
  RpcServer srv(0, 2);
  srv.handle<EchoReq, EchoResp>([](const EchoReq& r) {
    std::this_thread::sleep_for(std::chrono::milliseconds(500));
    EchoResp o; o.text = r.text; return o;
  });
  srv.start();
  RpcClient rpc;
  EchoResp p;
  auto t0 = std::chrono::steady_clock::now();
  CHECK(!rpc.call(NodeAddr{1, "127.0.0.1", srv.port()}, EchoReq{}, p, 100));
  CHECK(std::chrono::steady_clock::now() - t0 < std::chrono::milliseconds(400));
  srv.stop();
}

TEST(transport_fault_drop_and_clear) {
  RpcServer srv(0, 2);
  addEcho(srv, 3);
  srv.start();
  RpcClient rpc;
  NodeAddr a{3, "127.0.0.1", srv.port()};
  EchoResp p;
  FaultTable::instance().setDrop(3, true);
  CHECK(!rpc.call(a, EchoReq{}, p, 500));
  FaultTable::instance().clear();
  CHECK(rpc.call(a, EchoReq{}, p, 500));
  srv.stop();
}

TEST(transport_survives_server_restart) {
  RpcServer* srv = new RpcServer(0, 2);
  addEcho(*srv, 1);
  srv->start();
  uint16_t port = srv->port();
  RpcClient rpc;
  NodeAddr a{1, "127.0.0.1", port};
  EchoResp p;
  CHECK(rpc.call(a, EchoReq{}, p, 500));
  srv->stop();
  delete srv;
  RpcServer srv2(port, 2);
  addEcho(srv2, 1);
  srv2.start();
  std::this_thread::sleep_for(std::chrono::milliseconds(50));
  CHECK(rpc.call(a, EchoReq{}, p, 500));
  srv2.stop();
}

TEST(transport_unknown_message_closes_connection) {
  RpcServer srv(0, 2);
  srv.start();
  RpcClient rpc;
  EchoResp p;
  CHECK(!rpc.call(NodeAddr{1, "127.0.0.1", srv.port()}, EchoReq{}, p, 500));
  srv.stop();
}
