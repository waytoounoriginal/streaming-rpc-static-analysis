#include <grpcpp/grpcpp.h>
#include <grpcpp/support/client_interceptor.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <memory>
#include <mutex>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

// Directly include the UNMODIFIED upstream examples/cpp/interceptors/caching_interceptor.h
// (it uses std::cout/std::endl without including <iostream>, relying on caller include order).
#include "caching_interceptor.h"
#include "fixed_caching_interceptor.h"
#include "keyvaluestore.grpc.pb.h"

using grpc::CallbackServerContext;
using grpc::Channel;
using grpc::ClientContext;
using grpc::ClientReaderWriter;
using grpc::Server;
using grpc::ServerBidiReactor;
using grpc::ServerBuilder;
using grpc::ServerContext;
using grpc::ServerReaderWriter;
using grpc::Status;
using grpc::StatusCode;
using grpc::experimental::ClientInterceptorFactoryInterface;
using grpc::experimental::ClientRpcInfo;
using grpc::experimental::InterceptionHookPoints;
using grpc::experimental::Interceptor;
using grpc::experimental::InterceptorBatchMethods;
using keyvaluestore::KeyValueStore;
using keyvaluestore::Request;
using keyvaluestore::Response;

namespace {

std::string LookupValue(const std::string& key) {
  if (key == "key1") return "value1";
  if (key == "key2") return "value2";
  if (key == "key3") return "value3";
  return "";
}

struct ServerState {
  enum class Mode {
    CLEAN_OK,
    FAIL_AFTER_FIRST_KEY,
    FAIL_IMMEDIATELY_ON_READ,
    FAIL_POST_WRITES_DONE,
    DELAY_ON_WRITES_DONE,
  };

  Mode mode = Mode::CLEAN_OK;
  std::atomic<int> rpcs_started{0};
  std::atomic<int> read_requests{0};
  std::atomic<bool> last_was_cancelled{false};

  std::mutex mu;
  std::condition_variable cv;
  bool last_rpc_exited = false;
  std::vector<std::string> seen_keys;

  void Reset(Mode m) {
    mode = m;
    rpcs_started = 0;
    read_requests = 0;
    last_was_cancelled = false;
    std::lock_guard<std::mutex> lock(mu);
    last_rpc_exited = false;
    seen_keys.clear();
  }

  bool WaitForServerExit(int timeout_ms = 2000) {
    std::unique_lock<std::mutex> lock(mu);
    return cv.wait_for(lock, std::chrono::milliseconds(timeout_ms),
                       [this] { return last_rpc_exited; });
  }
};

class ConfigurableKeyValueService final : public KeyValueStore::Service {
 public:
  explicit ConfigurableKeyValueService(ServerState* state) : state_(state) {}

  Status GetValues(ServerContext* context,
                   ServerReaderWriter<Response, Request>* stream) override {
    state_->rpcs_started.fetch_add(1);
    Request req;
    int local_reads = 0;
    Status final_status = Status::OK;

    while (stream->Read(&req)) {
      ++local_reads;
      state_->read_requests.fetch_add(1);
      {
        std::lock_guard<std::mutex> lock(state_->mu);
        state_->seen_keys.push_back(req.key());
      }

      if (state_->mode == ServerState::Mode::FAIL_IMMEDIATELY_ON_READ) {
        final_status = Status(StatusCode::INTERNAL, "db failure");
        break;
      }
      if (state_->mode == ServerState::Mode::FAIL_AFTER_FIRST_KEY &&
          local_reads >= 2) {
        final_status = Status(StatusCode::INTERNAL, "db failure");
        break;
      }

      Response resp;
      resp.set_value(LookupValue(req.key()));
      if (!stream->Write(resp)) {
        break;
      }
    }

    if (final_status.ok()) {
      if (state_->mode == ServerState::Mode::FAIL_POST_WRITES_DONE) {
        final_status = Status(StatusCode::INTERNAL, "commit failed");
      } else if (state_->mode == ServerState::Mode::DELAY_ON_WRITES_DONE) {
        // Simulate server-side finalization/commit work after client WritesDone()
        std::this_thread::sleep_for(std::chrono::milliseconds(150));
        context->AddTrailingMetadata("x-server-commit", "committed");
      }
    }

    state_->last_was_cancelled.store(context->IsCancelled());
    {
      std::lock_guard<std::mutex> lock(state_->mu);
      state_->last_rpc_exited = true;
    }
    state_->cv.notify_all();
    return final_status;
  }

 private:
  ServerState* state_;
};

// Reproduces the exact reactor logic of upstream examples/cpp/interceptors/server.cc:90-120
// where OnReadDone(!ok) calls Finish(grpc::Status::CANCELLED).
class UpstreamExampleStyleService final : public KeyValueStore::CallbackService {
 public:
  ServerBidiReactor<Request, Response>* GetValues(
      CallbackServerContext* /*context*/) override {
    class Reactor : public ServerBidiReactor<Request, Response> {
     public:
      Reactor() { StartRead(&request_); }

      void OnReadDone(bool ok) override {
        if (!ok) {
          return Finish(grpc::Status::CANCELLED);
        }
        response_.set_value(LookupValue(request_.key()));
        StartWrite(&response_);
      }

      void OnWriteDone(bool ok) override {
        if (!ok) {
          return Finish(grpc::Status::CANCELLED);
        }
        StartRead(&request_);
      }

      void OnDone() override { delete this; }

     private:
      Request request_;
      Response response_;
    };
    return new Reactor();
  }
};

struct BackingStreamStats {
  std::atomic<int> pre_send_initial_metadata{0};
  std::atomic<int> post_recv_initial_metadata{0};
  std::atomic<int> pre_send_message{0};
  std::atomic<int> post_recv_message{0};
  std::atomic<int> pre_send_close{0};
  std::atomic<int> post_recv_status{0};
  std::atomic<int> pre_send_cancel{0};

  std::mutex mu;
  bool has_status = false;
  Status observed_status = Status::OK;
  std::string observed_trailer_commit;

  void Reset() {
    pre_send_initial_metadata = 0;
    post_recv_initial_metadata = 0;
    pre_send_message = 0;
    post_recv_message = 0;
    pre_send_close = 0;
    post_recv_status = 0;
    pre_send_cancel = 0;
    std::lock_guard<std::mutex> lock(mu);
    has_status = false;
    observed_status = Status::OK;
    observed_trailer_commit.clear();
  }
};

// Placed AFTER CachingInterceptor in the interceptor pipeline, so it ONLY
// observes the backing stream_ created via methods->GetInterceptedChannel().
class BackingObserverInterceptor : public Interceptor {
 public:
  explicit BackingObserverInterceptor(BackingStreamStats* stats)
      : stats_(stats) {}

  void Intercept(InterceptorBatchMethods* methods) override {
    if (methods->QueryInterceptionHookPoint(
            InterceptionHookPoints::PRE_SEND_INITIAL_METADATA)) {
      stats_->pre_send_initial_metadata.fetch_add(1);
    }
    if (methods->QueryInterceptionHookPoint(
            InterceptionHookPoints::POST_RECV_INITIAL_METADATA)) {
      stats_->post_recv_initial_metadata.fetch_add(1);
    }
    if (methods->QueryInterceptionHookPoint(
            InterceptionHookPoints::PRE_SEND_MESSAGE)) {
      stats_->pre_send_message.fetch_add(1);
    }
    if (methods->QueryInterceptionHookPoint(
            InterceptionHookPoints::POST_RECV_MESSAGE)) {
      stats_->post_recv_message.fetch_add(1);
    }
    if (methods->QueryInterceptionHookPoint(
            InterceptionHookPoints::PRE_SEND_CLOSE)) {
      stats_->pre_send_close.fetch_add(1);
    }
    if (methods->QueryInterceptionHookPoint(
            InterceptionHookPoints::POST_RECV_STATUS)) {
      stats_->post_recv_status.fetch_add(1);
      auto* s = methods->GetRecvStatus();
      auto* trailers = methods->GetRecvTrailingMetadata();
      std::lock_guard<std::mutex> lock(stats_->mu);
      stats_->has_status = true;
      if (s != nullptr) {
        stats_->observed_status = *s;
      }
      if (trailers != nullptr) {
        auto it = trailers->find("x-server-commit");
        if (it != trailers->end()) {
          stats_->observed_trailer_commit.assign(it->second.begin(),
                                                 it->second.end());
        }
      }
    }
    if (methods->QueryInterceptionHookPoint(
            InterceptionHookPoints::PRE_SEND_CANCEL)) {
      stats_->pre_send_cancel.fetch_add(1);
      return;
    }
    methods->Proceed();
  }

 private:
  BackingStreamStats* stats_;
};

class BackingObserverInterceptorFactory
    : public ClientInterceptorFactoryInterface {
 public:
  explicit BackingObserverInterceptorFactory(BackingStreamStats* stats)
      : stats_(stats) {}

  Interceptor* CreateClientInterceptor(ClientRpcInfo* /*info*/) override {
    return new BackingObserverInterceptor(stats_);
  }

 private:
  BackingStreamStats* stats_;
};

enum class InterceptorKind {
  NONE,
  UPSTREAM_BUGGY,
  FIXED,
};

std::shared_ptr<Channel> MakeChannel(const std::string& target,
                                     InterceptorKind kind,
                                     BackingStreamStats* observer_stats = nullptr) {
  grpc::ChannelArguments args;
  args.SetInt(GRPC_ARG_ENABLE_HTTP_PROXY, 0);
  std::vector<std::unique_ptr<ClientInterceptorFactoryInterface>> creators;
  if (kind == InterceptorKind::UPSTREAM_BUGGY) {
    creators.push_back(std::make_unique<CachingInterceptorFactory>());
  } else if (kind == InterceptorKind::FIXED) {
    creators.push_back(std::make_unique<FixedCachingInterceptorFactory>());
  }
  if (observer_stats != nullptr) {
    creators.push_back(
        std::make_unique<BackingObserverInterceptorFactory>(observer_stats));
  }
  if (creators.empty()) {
    return grpc::CreateCustomChannel(target, grpc::InsecureChannelCredentials(),
                                     args);
  }
  return grpc::experimental::CreateCustomChannelWithInterceptors(
      target, grpc::InsecureChannelCredentials(), args, std::move(creators));
}

struct SyncRunResult {
  struct Step {
    std::string key;
    bool write_ok = false;
    bool read_ok = false;
    std::string value;
  };
  std::vector<Step> steps;
  bool writes_done_ok = false;
  Status finish_status = Status::OK;
  long long finish_elapsed_ms = 0;
  bool completed_within_timeout = true;
};

void Check(bool cond, const std::string& msg, int* failures) {
  if (!cond) {
    ++(*failures);
    std::cerr << "[FAIL] " << msg << std::endl;
    std::cout << "  [ASSERTION FAILED] " << msg << std::endl;
  }
}

SyncRunResult RunSyncClient(std::shared_ptr<Channel> channel,
                            const std::vector<std::string>& keys,
                            bool stop_on_read_failure = false) {
  SyncRunResult result;
  auto stub = KeyValueStore::NewStub(channel);
  ClientContext ctx;
  std::unique_ptr<ClientReaderWriter<Request, Response>> stream =
      stub->GetValues(&ctx);

  bool broke_early = false;
  for (const auto& k : keys) {
    SyncRunResult::Step step;
    step.key = k;
    Request req;
    req.set_key(k);
    step.write_ok = stream->Write(req);
    Response resp;
    step.read_ok = stream->Read(&resp);
    step.value = resp.value();
    result.steps.push_back(step);
    if (stop_on_read_failure && (!step.write_ok || !step.read_ok)) {
      broke_early = true;
      break;
    }
  }

  if (!broke_early) {
    result.writes_done_ok = stream->WritesDone();
  }
  auto t0 = std::chrono::steady_clock::now();
  result.finish_status = stream->Finish();
  auto t1 = std::chrono::steady_clock::now();
  result.finish_elapsed_ms =
      std::chrono::duration_cast<std::chrono::milliseconds>(t1 - t0).count();
  return result;
}

SyncRunResult RunSyncFinishWithoutWritesDoneWithTimeout(
    std::shared_ptr<Channel> channel, const std::string& key, bool do_read,
    int timeout_ms = 3000) {
  struct Shared {
    std::mutex mu;
    std::condition_variable cv;
    bool done = false;
    SyncRunResult result;
  };
  auto shared = std::make_shared<Shared>();

  std::thread worker([shared, channel, key, do_read]() {
    SyncRunResult res;
    auto stub = KeyValueStore::NewStub(channel);
    ClientContext ctx;
    std::unique_ptr<ClientReaderWriter<Request, Response>> stream =
        stub->GetValues(&ctx);

    SyncRunResult::Step step;
    step.key = key;
    Request req;
    req.set_key(key);
    step.write_ok = stream->Write(req);
    if (do_read) {
      Response resp;
      step.read_ok = stream->Read(&resp);
      step.value = resp.value();
    }
    res.steps.push_back(step);

    // Intentionally skip stream->WritesDone() and call stream->Finish()
    auto t0 = std::chrono::steady_clock::now();
    res.finish_status = stream->Finish();
    auto t1 = std::chrono::steady_clock::now();
    res.finish_elapsed_ms =
        std::chrono::duration_cast<std::chrono::milliseconds>(t1 - t0).count();

    {
      std::lock_guard<std::mutex> lock(shared->mu);
      shared->result = std::move(res);
      shared->done = true;
    }
    shared->cv.notify_all();
  });

  bool finished = false;
  {
    std::unique_lock<std::mutex> lock(shared->mu);
    finished = shared->cv.wait_for(lock, std::chrono::milliseconds(timeout_ms),
                                   [&shared] { return shared->done; });
  }
  if (!finished) {
    worker.detach();
    SyncRunResult timeout_res;
    timeout_res.completed_within_timeout = false;
    return timeout_res;
  }
  worker.join();
  return shared->result;
}

// Mirrors upstream examples/cpp/interceptors/client.cc (ClientBidiReactor)
class CallbackKVClient : public grpc::ClientBidiReactor<Request, Response> {
 public:
  CallbackKVClient(std::shared_ptr<Channel> channel,
                   std::vector<std::string> keys)
      : stub_(KeyValueStore::NewStub(channel)), keys_(std::move(keys)) {
    stub_->async()->GetValues(&context_, this);
    request_.set_key(keys_[0]);
    StartWrite(&request_);
    StartCall();
  }

  void OnWriteDone(bool ok) override {
    write_ok_log_.push_back(ok);
    if (ok) {
      StartRead(&response_);
    }
  }

  void OnReadDone(bool ok) override {
    read_log_.push_back({keys_[counter_], ok, ok ? response_.value() : ""});
    if (ok) {
      std::cout << "  [Callback] " << request_.key() << " : "
                << response_.value() << std::endl;
      if (++counter_ < keys_.size()) {
        request_.set_key(keys_[counter_]);
        StartWrite(&request_);
      } else {
        StartWritesDone();
      }
    }
  }

  void OnDone(const Status& s) override {
    std::lock_guard<std::mutex> lock(mu_);
    final_status_ = s;
    done_ = true;
    cv_.notify_all();
  }

  bool Await(int timeout_ms = 3000) {
    std::unique_lock<std::mutex> lock(mu_);
    return cv_.wait_for(lock, std::chrono::milliseconds(timeout_ms),
                        [this] { return done_; });
  }

  Status final_status() {
    std::lock_guard<std::mutex> lock(mu_);
    return final_status_;
  }

  struct ReadEntry {
    std::string key;
    bool ok;
    std::string value;
  };
  std::vector<bool> write_ok_log_;
  std::vector<ReadEntry> read_log_;

 private:
  std::unique_ptr<KeyValueStore::Stub> stub_;
  std::vector<std::string> keys_;
  size_t counter_ = 0;
  ClientContext context_;
  Request request_;
  Response response_;
  std::mutex mu_;
  std::condition_variable cv_;
  bool done_ = false;
  Status final_status_;
};

// ClientBidiReactor that cancels the RPC via context_.TryCancel() BEFORE
// calling StartWritesDone() (Defect 2 regression).
class CancelBeforeWritesDoneReactor
    : public grpc::ClientBidiReactor<Request, Response> {
 public:
  CancelBeforeWritesDoneReactor(std::shared_ptr<Channel> channel,
                                std::string key, bool cancel_immediately)
      : stub_(KeyValueStore::NewStub(channel)),
        key_(std::move(key)),
        cancel_immediately_(cancel_immediately) {
    stub_->async()->GetValues(&context_, this);
    if (cancel_immediately_) {
      StartCall();
      context_.TryCancel();
    } else {
      request_.set_key(key_);
      StartWrite(&request_);
      StartCall();
    }
  }

  void OnWriteDone(bool ok) override {
    if (ok && !cancel_immediately_) {
      StartRead(&response_);
    }
  }

  void OnReadDone(bool ok) override {
    {
      std::lock_guard<std::mutex> lock(mu_);
      read_ok_ = ok;
      if (ok) {
        read_value_ = response_.value();
      }
    }
    // Intentionally cancel WITHOUT calling StartWritesDone().
    context_.TryCancel();
  }

  void OnDone(const Status& s) override {
    {
      std::lock_guard<std::mutex> lock(mu_);
      final_status_ = s;
      done_ = true;
    }
    cv_.notify_all();
  }

  bool Await(int timeout_ms = 3000) {
    std::unique_lock<std::mutex> lock(mu_);
    return cv_.wait_for(lock, std::chrono::milliseconds(timeout_ms),
                        [this] { return done_; });
  }

  Status final_status() {
    std::lock_guard<std::mutex> lock(mu_);
    return final_status_;
  }

  bool read_ok() {
    std::lock_guard<std::mutex> lock(mu_);
    return read_ok_;
  }

  std::string read_value() {
    std::lock_guard<std::mutex> lock(mu_);
    return read_value_;
  }

 private:
  std::unique_ptr<KeyValueStore::Stub> stub_;
  std::string key_;
  bool cancel_immediately_;
  ClientContext context_;
  Request request_;
  Response response_;
  std::mutex mu_;
  std::condition_variable cv_;
  bool done_ = false;
  bool read_ok_ = false;
  std::string read_value_;
  Status final_status_;
};

void PrintSyncResult(const std::string& label, const SyncRunResult& r,
                     const ServerState& srv) {
  std::cout << "  [" << label << "] steps=" << r.steps.size()
            << " server_reads=" << srv.read_requests.load()
            << " writes_done_ok=" << (r.writes_done_ok ? "true" : "false")
            << " finish_code=" << static_cast<int>(r.finish_status.error_code())
            << " finish_msg=\"" << r.finish_status.error_message() << "\""
            << " finish_ms=" << r.finish_elapsed_ms << std::endl;
  for (size_t i = 0; i < r.steps.size(); ++i) {
    const auto& s = r.steps[i];
    std::cout << "    step[" << i << "] key=" << s.key
              << " write_ok=" << (s.write_ok ? "true" : "false")
              << " read_ok=" << (s.read_ok ? "true" : "false")
              << " value=\"" << s.value << "\"" << std::endl;
  }
}

void PrintObserverStats(const std::string& label, const BackingStreamStats& st) {
  std::cout << "  [" << label << " BackingObserver] "
            << "pre_send_init=" << st.pre_send_initial_metadata.load()
            << " post_recv_init=" << st.post_recv_initial_metadata.load()
            << " pre_send_msg=" << st.pre_send_message.load()
            << " post_recv_msg=" << st.post_recv_message.load()
            << " pre_send_close=" << st.pre_send_close.load()
            << " post_recv_status=" << st.post_recv_status.load()
            << " pre_send_cancel=" << st.pre_send_cancel.load();
  if (st.has_status) {
    std::cout << " observed_code="
              << static_cast<int>(st.observed_status.error_code())
              << " observed_msg=\"" << st.observed_status.error_message()
              << "\" trailer_commit=\"" << st.observed_trailer_commit << "\"";
  } else {
    std::cout << " observed_status=<NONE>";
  }
  std::cout << std::endl;
}

class ScopedServer {
 public:
  explicit ScopedServer(grpc::Service* service) {
    ServerBuilder builder;
    int selected_port = 0;
    builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(),
                             &selected_port);
    builder.RegisterService(service);
    server_ = builder.BuildAndStart();
    target_ = "127.0.0.1:" + std::to_string(selected_port);
  }

  ~ScopedServer() {
    if (server_) {
      server_->Shutdown();
      server_->Wait();
    }
  }

  const std::string& target() const { return target_; }

 private:
  std::unique_ptr<Server> server_;
  std::string target_;
};

int RunFullSuite(bool trace_only_mode) {
  ServerState state;
  ConfigurableKeyValueService service(&state);
  ScopedServer srv(&service);
  int failures = 0;

  if (trace_only_mode) {
    std::cout << "=== TRACE RUN: Case A1 + Case B1 with Upstream CachingInterceptor ==="
              << std::endl;
    state.Reset(ServerState::Mode::FAIL_AFTER_FIRST_KEY);
    BackingStreamStats obs;
    auto ch = MakeChannel(srv.target(), InterceptorKind::UPSTREAM_BUGGY, &obs);
    auto res = RunSyncClient(ch, {"key1", "key2", "key2"});
    PrintSyncResult("TRACE_CASE_A1_UPSTREAM", res, state);
    PrintObserverStats("TRACE_CASE_A1_UPSTREAM", obs);
    Check(res.finish_status.error_code() == StatusCode::OK,
          "TRACE_CASE_A1_UPSTREAM expected masked OK", &failures);
    Check(res.steps.size() == 3 && res.steps[1].read_ok &&
              res.steps[1].value.empty() && res.steps[2].read_ok &&
              res.steps[2].value.empty(),
          "TRACE_CASE_A1_UPSTREAM expected phantom empty responses", &failures);

    state.Reset(ServerState::Mode::DELAY_ON_WRITES_DONE);
    obs.Reset();
    auto ch2 = MakeChannel(srv.target(), InterceptorKind::UPSTREAM_BUGGY, &obs);
    auto res2 = RunSyncClient(ch2, {"key1"});
    bool exited = state.WaitForServerExit(2000);
    std::cout << "  [TRACE_CASE_B1_UPSTREAM] server_exited=" << exited
              << " server_saw_cancelled="
              << (state.last_was_cancelled.load() ? "true" : "false")
              << std::endl;
    PrintSyncResult("TRACE_CASE_B1_UPSTREAM", res2, state);
    PrintObserverStats("TRACE_CASE_B1_UPSTREAM", obs);
    Check(exited && state.last_was_cancelled.load(),
          "TRACE_CASE_B1_UPSTREAM expected server exit with cancellation",
          &failures);
    Check(obs.post_recv_status.load() == 0 && !obs.has_status,
          "TRACE_CASE_B1_UPSTREAM expected skipped POST_RECV_STATUS",
          &failures);

    std::cout << "=== TRACE RUN: Case B1 with FixedCachingInterceptor ==="
              << std::endl;
    state.Reset(ServerState::Mode::DELAY_ON_WRITES_DONE);
    obs.Reset();
    auto ch3 = MakeChannel(srv.target(), InterceptorKind::FIXED, &obs);
    auto res3 = RunSyncClient(ch3, {"key1"});
    bool exited3 = state.WaitForServerExit(2000);
    std::cout << "  [TRACE_CASE_B1_FIXED] server_exited=" << exited3
              << " server_saw_cancelled="
              << (state.last_was_cancelled.load() ? "true" : "false")
              << std::endl;
    PrintSyncResult("TRACE_CASE_B1_FIXED", res3, state);
    PrintObserverStats("TRACE_CASE_B1_FIXED", obs);
    Check(exited3 && !state.last_was_cancelled.load(),
          "TRACE_CASE_B1_FIXED expected clean server exit without cancellation",
          &failures);
    Check(obs.post_recv_status.load() == 1 && obs.has_status &&
              obs.observed_status.error_code() == StatusCode::OK &&
              obs.observed_trailer_commit == "committed",
          "TRACE_CASE_B1_FIXED expected POST_RECV_STATUS OK + trailer",
          &failures);
    return failures == 0 ? 0 : 1;
  }

  std::cout << "=== T0a: Clean Server Happy Path (Upstream CachingInterceptor) ==="
            << std::endl;
  {
    state.Reset(ServerState::Mode::CLEAN_OK);
    auto ch = MakeChannel(srv.target(), InterceptorKind::UPSTREAM_BUGGY);
    auto r = RunSyncClient(ch, {"key1", "key2", "key1"});
    PrintSyncResult("T0a_UPSTREAM", r, state);
    Check(r.steps.size() == 3 && state.read_requests.load() == 2 &&
              r.writes_done_ok && r.finish_status.error_code() == StatusCode::OK,
          "T0a_UPSTREAM expected clean OK with 2 server reads", &failures);
    Check(r.steps[0].value == "value1" && r.steps[1].value == "value2" &&
              r.steps[2].value == "value1",
          "T0a_UPSTREAM expected value1, value2, value1", &failures);
  }

  std::cout << "\n=== T0b: Upstream examples/cpp/interceptors/server.cc (Finish(CANCELLED) on EOF) ==="
            << std::endl;
  {
    UpstreamExampleStyleService upstream_srv;
    ScopedServer srv2(&upstream_srv);
    auto ch_direct = MakeChannel(srv2.target(), InterceptorKind::NONE);
    auto ch_buggy = MakeChannel(srv2.target(), InterceptorKind::UPSTREAM_BUGGY);
    auto ch_fixed = MakeChannel(srv2.target(), InterceptorKind::FIXED);

    auto r_direct = RunSyncClient(ch_direct, {"key1", "key1"});
    auto r_buggy = RunSyncClient(ch_buggy, {"key1", "key1"});
    auto r_fixed = RunSyncClient(ch_fixed, {"key1", "key1"});
    std::cout << "  [T0b_NO_INTERCEPTOR] finish_code="
              << static_cast<int>(r_direct.finish_status.error_code())
              << " (1=CANCELLED)" << std::endl;
    std::cout << "  [T0b_UPSTREAM_BUGGY] finish_code="
              << static_cast<int>(r_buggy.finish_status.error_code())
              << " (masked to OK!)" << std::endl;
    std::cout << "  [T0b_FIXED]          finish_code="
              << static_cast<int>(r_fixed.finish_status.error_code())
              << " (propagated CANCELLED)" << std::endl;
    Check(r_direct.finish_status.error_code() == StatusCode::CANCELLED,
          "T0b_NO_INTERCEPTOR expected CANCELLED", &failures);
    Check(r_buggy.finish_status.error_code() == StatusCode::OK,
          "T0b_UPSTREAM_BUGGY expected masked OK", &failures);
    Check(r_fixed.finish_status.error_code() == StatusCode::CANCELLED,
          "T0b_FIXED expected propagated CANCELLED", &failures);
  }

  std::cout << "\n=== T1 (Case A1): Mid-Stream INTERNAL(\"db failure\") after 1st key + Retry ==="
            << std::endl;
  {
    state.Reset(ServerState::Mode::FAIL_AFTER_FIRST_KEY);
    auto r_buggy = RunSyncClient(
        MakeChannel(srv.target(), InterceptorKind::UPSTREAM_BUGGY),
        {"key1", "key2", "key2"});
    PrintSyncResult("T1_UPSTREAM_BUGGY", r_buggy, state);
    Check(r_buggy.steps.size() == 3 && state.read_requests.load() == 2 &&
              r_buggy.finish_status.error_code() == StatusCode::OK,
          "T1_UPSTREAM_BUGGY expected masked OK with 2 server reads", &failures);
    Check(r_buggy.steps[0].value == "value1" && r_buggy.steps[1].read_ok &&
              r_buggy.steps[1].value.empty() && r_buggy.steps[2].read_ok &&
              r_buggy.steps[2].value.empty(),
          "T1_UPSTREAM_BUGGY expected poisoned empty values on key2", &failures);

    state.Reset(ServerState::Mode::FAIL_AFTER_FIRST_KEY);
    auto r_fixed =
        RunSyncClient(MakeChannel(srv.target(), InterceptorKind::FIXED),
                      {"key1", "key2", "key2"});
    PrintSyncResult("T1_FIXED", r_fixed, state);
    Check(r_fixed.steps.size() == 3 && state.read_requests.load() == 2 &&
              r_fixed.finish_status.error_code() == StatusCode::INTERNAL &&
              r_fixed.finish_status.error_message() == "db failure",
          "T1_FIXED expected INTERNAL(\"db failure\")", &failures);
    Check(r_fixed.steps[0].read_ok && r_fixed.steps[0].value == "value1" &&
              !r_fixed.steps[1].read_ok && !r_fixed.steps[2].write_ok &&
              !r_fixed.steps[2].read_ok,
          "T1_FIXED expected failed Read on step[1] and failed Write/Read on retry",
          &failures);

    state.Reset(ServerState::Mode::FAIL_AFTER_FIRST_KEY);
    auto r_fixed_early =
        RunSyncClient(MakeChannel(srv.target(), InterceptorKind::FIXED),
                      {"key1", "key2", "key2"}, /*stop_on_read_failure=*/true);
    PrintSyncResult("T1b_FIXED_EARLY_BREAK", r_fixed_early, state);
    Check(r_fixed_early.steps.size() == 2 && state.read_requests.load() == 2 &&
              !r_fixed_early.writes_done_ok &&
              r_fixed_early.finish_status.error_code() == StatusCode::INTERNAL &&
              r_fixed_early.finish_status.error_message() == "db failure",
          "T1b_FIXED_EARLY_BREAK expected INTERNAL(\"db failure\") without WritesDone",
          &failures);
  }

  std::cout << "\n=== T2 (Case A1b): ClientBidiReactor (client.cc pattern) on Mid-Stream Failure ==="
            << std::endl;
  {
    state.Reset(ServerState::Mode::FAIL_AFTER_FIRST_KEY);
    CallbackKVClient c_buggy(
        MakeChannel(srv.target(), InterceptorKind::UPSTREAM_BUGGY),
        {"key1", "key2", "key2"});
    bool ok_wait = c_buggy.Await(3000);
    std::cout << "  [T2_UPSTREAM_BUGGY] completed=" << ok_wait
              << " on_done_code="
              << static_cast<int>(c_buggy.final_status().error_code())
              << " on_done_msg=\"" << c_buggy.final_status().error_message()
              << "\" server_reads=" << state.read_requests.load()
              << " reads_count=" << c_buggy.read_log_.size() << std::endl;
    Check(ok_wait && c_buggy.final_status().error_code() == StatusCode::OK &&
              state.read_requests.load() == 2 && c_buggy.read_log_.size() == 3,
          "T2_UPSTREAM_BUGGY expected masked OnDone(OK) after 3 reads",
          &failures);

    state.Reset(ServerState::Mode::FAIL_AFTER_FIRST_KEY);
    CallbackKVClient c_fixed(
        MakeChannel(srv.target(), InterceptorKind::FIXED),
        {"key1", "key2", "key2"});
    bool ok_wait_fixed = c_fixed.Await(3000);
    std::cout << "  [T2_FIXED] completed=" << ok_wait_fixed
              << " on_done_code="
              << static_cast<int>(c_fixed.final_status().error_code())
              << " on_done_msg=\"" << c_fixed.final_status().error_message()
              << "\" server_reads=" << state.read_requests.load()
              << " reads_count=" << c_fixed.read_log_.size();
    for (size_t i = 0; i < c_fixed.read_log_.size(); ++i) {
      std::cout << " | read[" << i << "](" << c_fixed.read_log_[i].key
                << ",ok=" << c_fixed.read_log_[i].ok << ",val=\""
                << c_fixed.read_log_[i].value << "\")";
    }
    std::cout << std::endl;
    Check(ok_wait_fixed &&
              c_fixed.final_status().error_code() == StatusCode::INTERNAL &&
              c_fixed.final_status().error_message() == "db failure" &&
              state.read_requests.load() == 2 &&
              c_fixed.read_log_.size() == 2 && c_fixed.read_log_[0].ok &&
              c_fixed.read_log_[0].value == "value1" &&
              !c_fixed.read_log_[1].ok,
          "T2_FIXED expected OnDone(INTERNAL, \"db failure\") and read[1].ok==false",
          &failures);
  }

  std::cout << "\n=== T3 (Case A2): Immediate Server Failure on 1st Key (0 responses) ==="
            << std::endl;
  {
    state.Reset(ServerState::Mode::FAIL_IMMEDIATELY_ON_READ);
    auto r_buggy = RunSyncClient(
        MakeChannel(srv.target(), InterceptorKind::UPSTREAM_BUGGY),
        {"key1", "key1"});
    PrintSyncResult("T3_UPSTREAM_BUGGY", r_buggy, state);
    Check(r_buggy.steps.size() == 2 && state.read_requests.load() == 1 &&
              r_buggy.finish_status.error_code() == StatusCode::OK &&
              r_buggy.steps[0].read_ok && r_buggy.steps[0].value.empty() &&
              r_buggy.steps[1].read_ok && r_buggy.steps[1].value.empty(),
          "T3_UPSTREAM_BUGGY expected masked OK and poisoned empty key1",
          &failures);

    state.Reset(ServerState::Mode::FAIL_IMMEDIATELY_ON_READ);
    auto r_fixed = RunSyncClient(
        MakeChannel(srv.target(), InterceptorKind::FIXED), {"key1", "key1"});
    PrintSyncResult("T3_FIXED", r_fixed, state);
    Check(r_fixed.steps.size() == 2 && state.read_requests.load() == 1 &&
              r_fixed.finish_status.error_code() == StatusCode::INTERNAL &&
              r_fixed.finish_status.error_message() == "db failure" &&
              !r_fixed.steps[0].read_ok && !r_fixed.steps[1].write_ok &&
              !r_fixed.steps[1].read_ok,
          "T3_FIXED expected INTERNAL(\"db failure\") and failed reads",
          &failures);
  }

  std::cout << "\n=== T4 (Case A3): Post-WritesDone Failure (all Reads ok, server fails at Finish) ==="
            << std::endl;
  {
    state.Reset(ServerState::Mode::FAIL_POST_WRITES_DONE);
    auto r_buggy = RunSyncClient(
        MakeChannel(srv.target(), InterceptorKind::UPSTREAM_BUGGY), {"key1"});
    PrintSyncResult("T4_UPSTREAM_BUGGY", r_buggy, state);
    Check(r_buggy.finish_status.error_code() == StatusCode::OK &&
              r_buggy.steps.size() == 1 && r_buggy.steps[0].read_ok &&
              r_buggy.steps[0].value == "value1",
          "T4_UPSTREAM_BUGGY expected masked OK", &failures);

    state.Reset(ServerState::Mode::FAIL_POST_WRITES_DONE);
    auto r_fixed = RunSyncClient(
        MakeChannel(srv.target(), InterceptorKind::FIXED), {"key1"});
    PrintSyncResult("T4_FIXED", r_fixed, state);
    Check(r_fixed.finish_status.error_code() == StatusCode::INTERNAL &&
              r_fixed.finish_status.error_message() == "commit failed" &&
              r_fixed.steps.size() == 1 && r_fixed.steps[0].read_ok &&
              r_fixed.steps[0].value == "value1",
          "T4_FIXED expected INTERNAL(\"commit failed\")", &failures);
  }

  std::cout << "\n=== T5 (Case B1) & T6 (Case B2): Unfinalized Stream Teardown, Server Cancellation, Trailers, & Downstream POST_RECV_STATUS ==="
            << std::endl;
  {
    state.Reset(ServerState::Mode::DELAY_ON_WRITES_DONE);
    BackingStreamStats obs_buggy;
    auto ch_buggy = MakeChannel(srv.target(), InterceptorKind::UPSTREAM_BUGGY,
                                &obs_buggy);
    auto r_buggy = RunSyncClient(ch_buggy, {"key1"});
    bool srv_exited = state.WaitForServerExit(2000);
    PrintSyncResult("T5_UPSTREAM_BUGGY", r_buggy, state);
    std::cout << "  [T5_UPSTREAM_BUGGY] server_exited=" << srv_exited
              << " server_saw_cancelled="
              << (state.last_was_cancelled.load() ? "true" : "false")
              << std::endl;
    PrintObserverStats("T6_UPSTREAM_BUGGY", obs_buggy);
    Check(r_buggy.finish_status.error_code() == StatusCode::OK && srv_exited &&
              state.last_was_cancelled.load() &&
              obs_buggy.post_recv_status.load() == 0 && !obs_buggy.has_status,
          "T5/T6_UPSTREAM_BUGGY expected server cancel + skipped POST_RECV_STATUS",
          &failures);

    state.Reset(ServerState::Mode::DELAY_ON_WRITES_DONE);
    BackingStreamStats obs_fixed;
    auto ch_fixed =
        MakeChannel(srv.target(), InterceptorKind::FIXED, &obs_fixed);
    auto r_fixed = RunSyncClient(ch_fixed, {"key1"});
    bool srv_exited_fixed = state.WaitForServerExit(2000);
    PrintSyncResult("T5_FIXED", r_fixed, state);
    std::cout << "  [T5_FIXED]          server_exited=" << srv_exited_fixed
              << " server_saw_cancelled="
              << (state.last_was_cancelled.load() ? "true" : "false")
              << std::endl;
    PrintObserverStats("T6_FIXED", obs_fixed);
    Check(r_fixed.finish_status.error_code() == StatusCode::OK &&
              srv_exited_fixed && !state.last_was_cancelled.load() &&
              obs_fixed.post_recv_status.load() == 1 && obs_fixed.has_status &&
              obs_fixed.observed_status.error_code() == StatusCode::OK &&
              obs_fixed.observed_trailer_commit == "committed",
          "T5/T6_FIXED expected clean server exit + POST_RECV_STATUS OK + trailer",
          &failures);
  }

  std::cout << "\n=== T8 (Defect 2): ClientBidiReactor Cancelled Before StartWritesDone() ==="
            << std::endl;
  {
    state.Reset(ServerState::Mode::CLEAN_OK);
    BackingStreamStats obs_t8a;
    auto reactor_t8a = std::make_unique<CancelBeforeWritesDoneReactor>(
        MakeChannel(srv.target(), InterceptorKind::FIXED, &obs_t8a), "key1",
        /*cancel_immediately=*/false);
    bool ok_t8a = reactor_t8a->Await(3000);
    bool srv_exited_t8a = state.WaitForServerExit(2000);
    Status st_t8a = ok_t8a ? reactor_t8a->final_status()
                           : Status(StatusCode::DEADLINE_EXCEEDED, "timeout");
    std::cout << "  [T8a_FIXED_CANCEL_AFTER_READ] completed=" << ok_t8a
              << " read_ok=" << reactor_t8a->read_ok()
              << " read_val=\"" << reactor_t8a->read_value() << "\""
              << " on_done_code=" << static_cast<int>(st_t8a.error_code())
              << " server_exited=" << srv_exited_t8a << std::endl;
    PrintObserverStats("T8a_FIXED_CANCEL_AFTER_READ", obs_t8a);
    Check(ok_t8a && reactor_t8a->read_ok() &&
              reactor_t8a->read_value() == "value1" &&
              st_t8a.error_code() == StatusCode::CANCELLED &&
              srv_exited_t8a && obs_t8a.post_recv_status.load() == 1,
          "T8a_FIXED_CANCEL_AFTER_READ expected OnDone(CANCELLED) without hang",
          &failures);
    if (!ok_t8a) {
      reactor_t8a.release();
    }

    state.Reset(ServerState::Mode::CLEAN_OK);
    BackingStreamStats obs_t8b;
    auto reactor_t8b = std::make_unique<CancelBeforeWritesDoneReactor>(
        MakeChannel(srv.target(), InterceptorKind::FIXED, &obs_t8b), "key1",
        /*cancel_immediately=*/true);
    bool ok_t8b = reactor_t8b->Await(3000);
    bool srv_exited_t8b = state.WaitForServerExit(2000);
    Status st_t8b = ok_t8b ? reactor_t8b->final_status()
                           : Status(StatusCode::DEADLINE_EXCEEDED, "timeout");
    std::cout << "  [T8b_FIXED_CANCEL_IMMEDIATELY] completed=" << ok_t8b
              << " on_done_code=" << static_cast<int>(st_t8b.error_code())
              << " server_exited=" << srv_exited_t8b << std::endl;
    PrintObserverStats("T8b_FIXED_CANCEL_IMMEDIATELY", obs_t8b);
    Check(ok_t8b && st_t8b.error_code() == StatusCode::CANCELLED &&
              srv_exited_t8b && obs_t8b.post_recv_status.load() == 1,
          "T8b_FIXED_CANCEL_IMMEDIATELY expected OnDone(CANCELLED) without hang",
          &failures);
    if (!ok_t8b) {
      reactor_t8b.release();
    }

    // Verify ClientBidiReactor happy path with server-side delay + trailers
    state.Reset(ServerState::Mode::DELAY_ON_WRITES_DONE);
    BackingStreamStats obs_t8c;
    auto reactor_t8c = std::make_unique<CallbackKVClient>(
        MakeChannel(srv.target(), InterceptorKind::FIXED, &obs_t8c),
        std::vector<std::string>{"key1", "key2", "key1"});
    bool ok_t8c = reactor_t8c->Await(3000);
    bool srv_exited_t8c = state.WaitForServerExit(2000);
    Status st_t8c = ok_t8c ? reactor_t8c->final_status()
                           : Status(StatusCode::DEADLINE_EXCEEDED, "timeout");
    std::cout << "  [T8c_FIXED_CALLBACK_HAPPY] completed=" << ok_t8c
              << " on_done_code=" << static_cast<int>(st_t8c.error_code())
              << " server_reads=" << state.read_requests.load()
              << " reads_count=" << reactor_t8c->read_log_.size()
              << " server_exited=" << srv_exited_t8c
              << " server_saw_cancelled="
              << (state.last_was_cancelled.load() ? "true" : "false")
              << std::endl;
    PrintObserverStats("T8c_FIXED_CALLBACK_HAPPY", obs_t8c);
    Check(ok_t8c && st_t8c.error_code() == StatusCode::OK &&
              state.read_requests.load() == 2 &&
              reactor_t8c->read_log_.size() == 3 && srv_exited_t8c &&
              !state.last_was_cancelled.load() &&
              obs_t8c.post_recv_status.load() == 1 &&
              obs_t8c.observed_trailer_commit == "committed",
          "T8c_FIXED_CALLBACK_HAPPY expected clean OnDone(OK) + trailer",
          &failures);
    if (!ok_t8c) {
      reactor_t8c.release();
    }
  }

  std::cout << "\n=== T9 (Defect 3): Sync ClientReaderWriter::Finish() Without WritesDone() ==="
            << std::endl;
  {
    state.Reset(ServerState::Mode::CLEAN_OK);
    BackingStreamStats obs_t9a;
    auto r_t9a = RunSyncFinishWithoutWritesDoneWithTimeout(
        MakeChannel(srv.target(), InterceptorKind::FIXED, &obs_t9a), "key1",
        /*do_read=*/true, 3000);
    bool srv_exited_t9a = state.WaitForServerExit(2000);
    std::cout << "  [T9a_FIXED_NO_WRITES_DONE_OK] completed="
              << r_t9a.completed_within_timeout
              << " finish_code=" << static_cast<int>(r_t9a.finish_status.error_code())
              << " finish_ms=" << r_t9a.finish_elapsed_ms
              << " server_exited=" << srv_exited_t9a << std::endl;
    if (r_t9a.completed_within_timeout) {
      PrintObserverStats("T9a_FIXED_NO_WRITES_DONE_OK", obs_t9a);
    }
    Check(r_t9a.completed_within_timeout &&
              r_t9a.finish_status.error_code() == StatusCode::OK &&
              r_t9a.steps.size() == 1 && r_t9a.steps[0].read_ok &&
              r_t9a.steps[0].value == "value1" && srv_exited_t9a &&
              obs_t9a.pre_send_close.load() == 1 &&
              obs_t9a.post_recv_status.load() == 1,
          "T9a_FIXED_NO_WRITES_DONE_OK expected clean Finish(OK) without deadlock",
          &failures);

    state.Reset(ServerState::Mode::FAIL_POST_WRITES_DONE);
    BackingStreamStats obs_t9b;
    auto r_t9b = RunSyncFinishWithoutWritesDoneWithTimeout(
        MakeChannel(srv.target(), InterceptorKind::FIXED, &obs_t9b), "key1",
        /*do_read=*/true, 3000);
    bool srv_exited_t9b = state.WaitForServerExit(2000);
    std::cout << "  [T9b_FIXED_NO_WRITES_DONE_ERR] completed="
              << r_t9b.completed_within_timeout
              << " finish_code=" << static_cast<int>(r_t9b.finish_status.error_code())
              << " finish_msg=\"" << r_t9b.finish_status.error_message() << "\""
              << " finish_ms=" << r_t9b.finish_elapsed_ms
              << " server_exited=" << srv_exited_t9b << std::endl;
    if (r_t9b.completed_within_timeout) {
      PrintObserverStats("T9b_FIXED_NO_WRITES_DONE_ERR", obs_t9b);
    }
    Check(r_t9b.completed_within_timeout &&
              r_t9b.finish_status.error_code() == StatusCode::INTERNAL &&
              r_t9b.finish_status.error_message() == "commit failed" &&
              srv_exited_t9b && obs_t9b.pre_send_close.load() == 1 &&
              obs_t9b.post_recv_status.load() == 1,
          "T9b_FIXED_NO_WRITES_DONE_ERR expected INTERNAL(\"commit failed\") without deadlock",
          &failures);

    state.Reset(ServerState::Mode::CLEAN_OK);
    BackingStreamStats obs_t9c;
    auto r_t9c = RunSyncFinishWithoutWritesDoneWithTimeout(
        MakeChannel(srv.target(), InterceptorKind::FIXED, &obs_t9c), "key1",
        /*do_read=*/false, 3000);
    bool srv_exited_t9c = state.WaitForServerExit(2000);
    std::cout << "  [T9c_FIXED_NO_READ_NO_WRITES_DONE] completed="
              << r_t9c.completed_within_timeout
              << " finish_code=" << static_cast<int>(r_t9c.finish_status.error_code())
              << " finish_ms=" << r_t9c.finish_elapsed_ms
              << " server_exited=" << srv_exited_t9c << std::endl;
    if (r_t9c.completed_within_timeout) {
      PrintObserverStats("T9c_FIXED_NO_READ_NO_WRITES_DONE", obs_t9c);
    }
    Check(r_t9c.completed_within_timeout &&
              r_t9c.finish_status.error_code() == StatusCode::OK &&
              srv_exited_t9c && obs_t9c.pre_send_close.load() == 1 &&
              obs_t9c.post_recv_status.load() == 1,
          "T9c_FIXED_NO_READ_NO_WRITES_DONE expected clean Finish(OK) without deadlock",
          &failures);
  }

  std::cout << "\n=== Summary ===" << std::endl;
  std::cout << "  assertions_failed=" << failures << std::endl;
  return failures == 0 ? 0 : 1;
}

}  // namespace

int main(int argc, char** argv) {
  bool trace_only = false;
  for (int i = 1; i < argc; ++i) {
    if (std::strcmp(argv[i], "--trace-only") == 0) {
      trace_only = true;
    }
  }
  return RunFullSuite(trace_only);
}
