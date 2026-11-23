# Candidate Static-Analysis Findings & Upstream Disclosure Drafts

This document tracks protocol-conformance defects and lifecycle issues identified across open-source C++ gRPC repositories during our static analysis evaluation.

For academic and reporting integrity, we separate **evidence provenance categories** from **canonical bug/check IDs**:

### Evidence Provenance Categories (A–D)
- **Category A — Confirmed Historical Defects:** Upstream issues/PRs already acknowledged or patched in repository version history (e.g., `nvidia-riva/cpp-clients` PR #56/#57, WeNet WebSocket Issue #813 / PR #911).
- **Category B — Production Schema Invariants:** Ordering/`oneof` contracts documented in active `.proto` schemas (`storage.proto`, `cloud_speech.proto`, `local_cas.proto`, `wenet.proto`).
- **Category C — Synthetic Fault Injection:** Controlled mutations for checker unit evaluation (`poc/client_bad_*.cpp`).
- **Category D — Candidate Upstream Findings (`[CANDIDATE / UNCONFIRMED UPSTREAM]`):** Unconfirmed protocol-conformance defects in current upstream C++ revisions. Local `libgrpc++ 1.72.0` runtime verification confirms reproducibility (`Reproduced locally`), **not** upstream maintainer confirmation.

### Canonical ID Naming Convention
To avoid any ambiguity between Categories **A–D** and numbered test items (legacy harnesses previously used repo-prefixed labels like `1A`, `2B`, `3D`, `4A`), every finding or control in `docs/`, `reproductions/`, and `latex/` uses non-colliding canonical IDs:
- **`CD-01`..`CD-13`** — **Category D** gRPC streaming protocol/typestate candidate bugs (`CD` = *Category D*; `CD-06` is retracted as a standalone bug and retained solely as a defensive hardening note under `CD-05`).
- **`CTL-01`..`CTL-04`** — **Conforming / Guard Controls** (True Negatives at design/runtime; note intraprocedural static checking yields `FP` on `CTL-03`, `CTL-04`, and `DoFinish`).
- **`FP-01`..`FP-02`** — **False Positives / Retracted Claims** (dead code or misattributed earlier claims).
- **`INC-01`..`INC-03`** — **Incidental Non-Protocol C++ Bugs** noticed during auditing/testing (outside session-type scope).

---

## 1. Master Registry of Category D Candidate Bugs & Related Checks

### 1.1 Category D Candidate Protocol Bugs (`CD-01`..`CD-13` — All `[UNCONFIRMED UPSTREAM]`)

| Canonical ID | Repository & Location | Level | Analyzer Detected? | Local Runtime Verdict | Summary & Legacy Harness Tag |
| :--- | :--- | :---: | :---: | :--- | :--- |
| **`CD-01`** | **`grpc/grpc`**: `examples/cpp/interceptors/caching_interceptor.h:39–116` | L1 | Yes (`39:1`) | **Reproduced** | `CachingInterceptor::Intercept` omits `stream_->Finish()`, masks status to `OK` (`PRE_RECV_STATUS`), caches empty reads, fires `RST_STREAM(8)`, skips `POST_RECV_STATUS` *(repro tags: `T0a`–`T9c`)*. |
| **`CD-02`** | **`apache/arrow`**: `grpc_client.cc:907` (`ListFlights`; `main:935`) | L1 | Yes (`907:9`) | **Reproduced** | `RETURN_NOT_OK(internal::FromProto(...))` skips `Finish()`, dropping `POST_RECV_STATUS` / `CallCompleted()` *(legacy: `Bug 1A` / `T1b`, `T1c`)*. |
| **`CD-03`** | **`apache/arrow`**: `grpc_client.cc:910–911` (`ListFlights`; `main:938–939`) | L1 | Yes (`911:9`) | **Reproduced** | `TryCancel(); RETURN_NOT_OK(stop_token.Poll())` skips `Finish()` (`POST_RECV_STATUS=0`, `CallCompleted=0`) *(legacy: `Bug 1B` / `T2a`, `T2b`)*. |
| **`CD-04`** | **`apache/arrow`**: `grpc_client.cc:938–939` (`ListActions`; `main:966–967`) | L1 | Yes (`939:9`) | **Reproduced** | `TryCancel(); RETURN_NOT_OK(stop_token.Poll())` skips `Finish()` (`POST_RECV_STATUS=0`, `CallCompleted=0`) *(legacy: `Bug 1D` / `T3b`)*. |
| **`CD-05`** | **`apache/arrow`**: `grpc_client.cc:1074` (`AuthenticateInternal`; `main:1100`) | L1 | Yes (`1074:9`) | **Reproduced** | `RETURN_NOT_OK(auth_handler_->Authenticate(...))` skips `Finish()` (`POST_RECV_STATUS=0`; defensive hardening note: `!finished_writes` at `1077–1081` / `main:1108–1111` also omits `Finish()` syntactically) *(legacy: `Bug 1E-R1` / `T4b`)*. |
| **`CD-06`** | **`apache/arrow`**: `grpc_client.cc:1077–1081` (`AuthenticateInternal`; `main:1108–1111`) | L1 | Yes (`1079:9`) | **Retracted (standalone)** *(defensive note under `CD-05`)* | `if (!finished_writes)` omits `Finish()` syntactically, **but** `WritesDone()` returned `true` in `T4c_immediate_nodelay`, `T4c_delayed_writesdone`, and `T5c_delayed_wd` over HTTP/2 (`PRE_SEND_CLOSE=1, PRE_SEND_CANCEL=0`). Retracted as a standalone bug claim and retained solely as a 1-line defensive hardening note under `CD-05` *(legacy: `Bug 1E-R2` / `T4c`, `T5c_delayed_wd`)*. |
| **`CD-07`** | **`BuildGrid/buildbox`**: `buildboxcommon_grpccasclient.cpp:1317–1323` (`master:1349–1355`) | L1 | Yes (`1317:1`; `OSS-05` total `7` errors incl. `CXXThrowExpr` `CompoundStmt` fallthrough) | **Reproduced** *(MR `!863` intentional non-blocking design)* | `~GrpcStagedDirectory()` skips cleanup `Read()` + `Finish()` per MR `!863` (`3400575c`) intentional non-blocking client design (while `casd` deletes async), violating `local_cas.proto`, firing `RST_STREAM(8)`, aborting ack `Write()`, skipping `POST_RECV_STATUS`, and risking immediate `HardLinkStager` restage races. *(`Suite 1D` `INTERNAL` error-loss overclaim retracted: `buildboxcasd` only logs cleanup errors.)* *(legacy: `Bug 4A` / `Suite 1`)*. |
| **`CD-08`** | **`BuildGrid/buildbox`**: `buildboxcommon_grpccasclient.cpp:534, 546` | L1 | Yes (`534, 546`) | **Reproduced** | Uncaught `std::system_error` / `runtime_error` in `uploadFdRegion()` unwinds `Write()` stream without `Finish()` *(sibling `fetchStream:344–346` shares early-return `Finish()` omission)* *(legacy: `Bug 4B` / `Suite 2A`)*. |
| **`CD-09`** | **`BuildGrid/buildbox`**: `buildboxcommon_grpccasclient.cpp:381` | L1 | Yes (`381:9`) | **Reproduced** | Uncaught `std::system_error` in `download()` unwinds `Read()` stream without `Finish()` *(sibling `fetchStream:344–346` noted)* *(legacy: `Bug 4B` / `Suite 2B`)*. |
| **`CD-10`** | **`triton-client`**: `grpc_client.cc:1447` (`AsyncStreamInfer` pre-`StartStream`) | L1 | Audited *(modeled as `S_UNINITIALIZED`)* | **Reproduced** (`0xC0000005`) | Calling `AsyncStreamInfer()` before `StartStream()` (violating `grpc_client.h:633–634` documented precondition) invokes `grpc_stream_->Write()` on null pointer without defensive guard *(legacy: `Bug 2A-2` / `2a_zero`, `2a_aa`)*. |
| **`CD-11`** | **`triton-client`**: `grpc_client.cc:1447` (`AsyncStreamInfer` post-`StopStream`) | L1 | Yes (`1447:9`) | **Reproduced** *(returns closed + timer skew)* | `StopStream()` leaves `grpc_stream_` non-null and `enable_stream_stats_` unchanged; post-`Finish()` `Write()` returns `"Stream has been closed."` and leaks a phantom `RequestTimers` entry at line `1445` *(legacy: `Bug 2B` / `2b_after_stop`)*. |
| **`CD-12`** | **`wenet-e2e/wenet`**: `grpc_server.cc:155 -> 52` (`operator()`) | L1 | Yes (`143:1` generic end-of-function leak on `operator()`, not `155:9`) | **Reproduced** (`exit_code=3`) | Empty stream (`WritesDone()` with 0 msgs) calls `OnSpeechEnd()` with `feature_pipeline_ == nullptr` (`CHECK` abort); Cat. A WebSocket twin in PR #911 *(legacy: `Test 3A`)*. |
| **`CD-13`** | **`wenet-e2e/wenet`**: `grpc_server.cc:146–150` (`operator()`) | L2 | Audited *(not analyzer-detected on incoming server `Read()`)* | **Reproduced** *(inverse `nbest_=0` leak)* | Missing `has_decode_config()` check drops 1st `audio_data` chunk and resets `nbest_=0`, causing `SerializeResult()` to emit all `K=3` candidates; `nbest_ <= 0` clamping also omitted *(legacy: `Test 3B`)*. |

### 1.2 Non-D Checks Tested Alongside Category D (Controls, False Positives & Incidental C++ Bugs)

| ID | Category / Role | Repository & Location | Status & Mapping Note |
| :--- | :--- | :--- | :--- |
| **`CTL-01`** | Conforming Control (`TN` on `GrpcResultStream`; `FP` on `DoFinish`) | **`apache/arrow`**: `GrpcResultStream` (`496–559`, destructor `504–514`), `FinishableDataStream::DoFinish` (`271`, explicit non-RAII) | `GrpcResultStream` verified conforming (`T0a`, `T0b`, `OSS-02` `TN`); `DoFinish` (`OSS-13`) triggers intraprocedural `FP` (`2` diags: `1` error + `1` `CONDITIONAL_VERIFICATION` warning) due to `bool finished_`. |
| **`CTL-02`** | Conforming Control (`TN`) | **`BuildGrid/buildbox`**: `GrpcCASClient::upload(string)` (`433–505`) | Verified conforming (`Suite 2C`, `OSS-14` `TN` with `0` diagnostics). |
| **`CTL-03`** | Guard Non-Bug Control | **`triton-client`**: `StartStream`/`StopStream` guards (`1360, 1367, 1404`) | Properly guarded upstream (`1_guards`); `OSS-08` triggers intraprocedural `FP` (`1` error) due to `std::thread` / `joinable()`. |
| **`CTL-04`** | Non-Issue Control (gRPC Ops) | **`wenet-e2e/wenet`**: `GrpcClient` concurrent `Read`/`Write` | Passes `25/25` sequential + `10/10` parallel (`Test 3C`; non-atomic `bool done_` at `grpc_client.h:62` noted); `OSS-06` triggers intraprocedural `FP` (`2` errors) due to `std::thread t_`. |
| **`FP-01`** | Unreachable AST False Positive | **`apache/arrow`**: `ListActions` (`grpc_client.cc:935`; `main:963`) | Syntactically flagged by AST checker, unreachable because `FromProto(ActionType)` always returns `Status::OK()` *(legacy: `Bug 1C` / `T3a`)*. |
| **`FP-02`** | Retracted Earlier Claim | **`apache/arrow`**: `AuthenticateInternal` (`592–624` wrong lines) | Retracted as fabricated (`588–626` is `GrpcGarbageBin`; real line `1089` calls `Finish()`) *(legacy: `Bug 1E` / `T4a`)*. |
| **`INC-01`** | Incidental Non-Protocol Bug | **`BuildGrid/buildbox`**: `CasInstance::processWriteRequest` (`casd/buildboxcasd_casinstance.cpp:196–200`) | Missing `return` on temporary `grpc::Status(OUT_OF_RANGE, ...)` (`Suite 3A`–`3C`, `0` compiler warnings under `-Wall -Wextra`). |
| **`INC-02`** | Incidental C++ UB | **`triton-client`**: `enable_stream_stats_` (`grpc_client.h:674`, `1737–1745`) | Uninitialized `bool` member (`-Weffc++`) *(legacy: `Bug 2A-1`)*. |
| **`INC-03`** | Incidental Queue Cleanup Bug | **`triton-client`**: `ongoing_stream_request_timers_` (`grpc_client.cc:1401–1420`) | Stale timer retained on `StopStream(true)` mid-flight cancel (`2d_inflight_cancel`), masked upstream by `grpc_cancellation_test.cc` passing `enable_stats=false`. |

### 1.3 Other Evaluated Items Outside the 5 `reproductions/` Harnesses
- **Category A (Confirmed Historical):** `nvidia-riva/cpp-clients` (`streaming_s2s_client.cc`, PR #56/#57 concurrent `Finish()`/`Read()` race); `wenet` WebSocket PR #911.
- **Confirmed Conforming Controls Yielding Static `FP`s (`google-cloud-cpp`):** `GrpcStub::InsertObjectMedia` (`stub.cc:325`, `OSS-10`) & `UploadChunk` (`stub.cc:620`, `OSS-11`) are conforming controls at runtime/design, **but** under unmodified single-function AST analysis without wrapper/caller summaries in Dataset 2 they trigger **false positives (`FP`)** with **3 error diagnostics each** (`OSS-10` and `OSS-11`).
- **Locally Archived / Excluded:** `P4 PI` (`SimpleRouterMgr` joinable thread) and `Stratum` (`AdminService::SetPackage` laxity) are excluded from the thesis reproduction set (`repro/p4-pi-stratum` remains local/archived).

---

## 2. Detailed Technical Analysis & Reproducers

### 1. Apache Arrow Flight (`apache/arrow`) — [`CD-02`..`CD-05`, `FP-01`, `FP-02`]
* **Source:** `cpp/src/arrow/flight/transport/grpc/grpc_client.cc` (audited at `fb767a7`; verified unfixed on `main` `d74964a3`, post-`GH-49818`)
* **Root Cause:**
  Arrow Flight includes higher-level stream abstractions (`GrpcResultStream` at lines `496–559` and `FinishableDataStream` at lines `262–314`, control **`CTL-01`**). Only `GrpcResultStream` (`~GrpcResultStream()` at lines `504–514`) performs RAII teardown calling `rpc_.context.TryCancel()` and `stream_->Finish()` upon destruction; `FinishableDataStream` inherits `~TransportDataStream() = default;` and performs `DoFinish()` explicitly via `ClientDataStream::Finish(Status)` rather than destructor RAII.
  
  However, `GrpcClientImpl::ListFlights` (`fb767a7:892–914`, `main:920–942`) and `GrpcClientImpl::ListActions` (`fb767a7:923–941`, `main:951–969`) bypass these wrappers and manage raw `std::unique_ptr<grpc::ClientReader<...>>` handles directly (while `AuthenticateInternal` at `fb767a7:1067–1091`, `main:1095–1121` wraps `ClientReaderWriter`—via `GrpcClientHandshakeStream` on `main` post-`GH-49818`):

  ```cpp
  std::unique_ptr<::grpc::ClientReader<pb::FlightInfo>> stream(
      stub_->ListFlights(&rpc.context, pb_criteria));

  std::vector<FlightInfo> flights;
  pb::FlightInfo pb_info;
  while (!options.stop_token.IsStopRequested() && stream->Read(&pb_info)) {
    FlightInfo::Data info_data;
    RETURN_NOT_OK(internal::FromProto(pb_info, &info_data)); // Early return 1 (fb767a7:907 / main:935)
    flights.emplace_back(std::move(info_data));
  }
  if (options.stop_token.IsStopRequested()) rpc.context.TryCancel();
  RETURN_NOT_OK(options.stop_token.Poll());                  // Early return 2 (fb767a7:911 / main:939)
  listing->reset(new SimpleFlightListing(std::move(flights)));
  return FromGrpcStatus(stream->Finish(), &rpc.context);     // Skipped on early return!
  ```

* **Impact & Reproducer (Verified on `libgrpc++ 1.72.0`):**
  1. *Deserialization Failure (`ListFlights` `fb767a7:907` / `main:935` vs. `ListActions` `FP-01`):* In `ListFlights`, `internal::FromProto(pb::FlightInfo, ...)` fails when the server returns `FlightDescriptor::UNKNOWN` or an invalid `Location` URI, exiting immediately without `Finish()`. By contrast, `ListActions`'s statically flagged `FromProto(pb::ActionType, ...)` check (`fb767a7:935`, `main:963`) unconditionally returns `Status::OK()` (`serialization_internal.cc:124-128`) and is therefore an unreachable path-insensitive false positive (`FP-01`).
  2. *StopToken Cancellation (`ListFlights` `fb767a7:910–911` / `main:938–939`, `ListActions` `fb767a7:938–939` / `main:966–967`):* Both call `rpc.context.TryCancel()` followed by `RETURN_NOT_OK(options.stop_token.Poll())`, exiting without `stream->Finish()`. Runtime testing confirms `TryCancel()` alone does not fire `POST_RECV_STATUS`.
  3. *AuthenticateInternal (`fb767a7:1067–1091`, `main:1095–1121`):* Unlike earlier misattributed notes citing lines `592-624` (`GrpcGarbageBin`, retracted as `FP-02`), real `AuthenticateInternal` DOES call `Finish()` on its main path (`fb767a7:1089`, `main:1119`, plus `main:1103–1105` `if (stream.finished())`). However, `fb767a7:1074` / `main:1100` (`RETURN_NOT_OK(auth_handler_->Authenticate(...))`) omits `Finish()` when authentication fails after a clean read (`CD-05`, confirmed in `T4b_handler_reject`). The `!finished_writes` branch (`fb767a7:1077–1081`, `main:1108–1111`) also syntactically omits `Finish()`, **but** `WritesDone()` returned `true` across `T4c_immediate_nodelay`, `T4c_delayed_writesdone`, and `T5c_delayed_wd` over HTTP/2 (`PRE_SEND_CLOSE=1`), so `CD-06` is retracted as a standalone bug claim and noted solely as secondary defensive hardening alongside `CD-05`.
  4. *Consequence:* While `~ClientContext()` cancels and reclaims the C-core HTTP/2 call (`RST_STREAM`), skipping `stream->Finish()` prevents gRPC core from starting `RECV_STATUS_ON_CLIENT`, so `InterceptionHookPoints::POST_RECV_STATUS` and registered `ClientMiddleware::CallCompleted(status)` / `ReceivedHeaders()` callbacks never execute and trailing server status/metadata are discarded.

---

### 2. Triton Inference Server C++ Client (`triton-inference-server/client`) — [`CD-10`, `CD-11`, `INC-02`, `INC-03`]
* **Source:** `src/c++/library/grpc_client.h` (`671–677`), `grpc_client.cc` (`1355–1461`, `1680–1771`)
* **Root Cause:**
  `InferenceServerGrpcClient` manages an asynchronous worker thread (`stream_worker_`) and a bidirectional stream pointer `grpc_stream_`:
  
  ```cpp
  Error InferenceServerGrpcClient::StopStream(bool cancel_requests) {
    if (stream_worker_.joinable()) {
      if (cancel_requests) {
        stream_cancel_requested_.store(true, std::memory_order_release);
        grpc_context_.TryCancel();
      } else {
        grpc_stream_->WritesDone();
      }
      stream_worker_.join(); // Calls grpc_stream_->Finish() at line 1734
      // Issue: grpc_stream_.reset(), enable_stream_stats_ = false,
      // and ongoing_stream_request_timers_ draining are all omitted!
    }
    return Error::Success;
  }

  Error InferenceServerGrpcClient::AsyncStreamInfer(...) {
    // INC-02: enable_stream_stats_ is uninitialized if StartStream() was never called
    if (enable_stream_stats_) { ... }
    // CD-10 / CD-11: Missing active-stream guard for grpc_stream_ / stream_worker_
    bool ok = grpc_stream_->Write(infer_request_); // Line 1447
  }
  ```

* **Impact & Reproducer (Verified on `libgrpc++ 1.72.0`):**
  1. *Premature Infer (`CD-10`, `INC-02`):* Although `grpc_client.h:633–634` documents that `StartStream()` must precede `AsyncStreamInfer()`, unlike sibling methods (`StartStream`, `StopStream`, `PreRunProcessing` at lines `1360`, `1367`, `1404`), `AsyncStreamInfer()` has no defensive guard. Calling it before `StartStream()` branches on uninitialized `enable_stream_stats_` (`grpc_client.h:674`, `-Weffc++` warning) and dereferences `grpc_stream_ == nullptr` at line `1447`, triggering an immediate segmentation fault (`0xC0000005`).
  2. *Use-After-Stop & Mid-Flight Cancel Queue Corruption (`CD-11`, `INC-03`):* Calling `AsyncStreamInfer()` after `StopStream()` invokes `grpc_stream_->Write()` on a finished stream (`S2_FINISHED`). On `libgrpc++ 1.72.0`, `Write()` returns `false` (`Error("Stream has been closed.")`) rather than crashing, **but** because `StopStream()` neither resets `grpc_stream_` nor clears `enable_stream_stats_`, `AsyncStreamInfer()` pushes a phantom `RequestTimers` entry at line `1445` before `Write()` fails and never pops it—corrupting latency statistics (`89.51 ms`–`122.88 ms` skew) in subsequent `StartStream()` sessions. Similarly, cancelling an in-flight RPC via `StopStream(true)` (`INC-03`) leaves orphaned timers in `ongoing_stream_request_timers_` (`290.14 ms` skew in Session 2), masked in upstream `grpc_cancellation_test.cc` because that test passes `enable_stats=false` despite `StartStream()`'s default `true`. Because `ongoing_stream_request_timers_` is a `std::queue` in public `grpc_client.h`, draining it under `stream_mutex_` inside `StopStream()` bounds both `INC-03` and any mid-stream `Write() == false` timers without breaking header ABI.

---

### 3. WeNet ASR Server (`wenet-e2e/wenet`) — [`CD-12`, `CD-13`, `CTL-04`]
* **Source:** `runtime/core/grpc/grpc_server.cc` (lines `50–55`, `90–104`, `143–163`)
* **Root Cause:**
  In `GrpcConnectionHandler::operator()`, the server reads incoming frames from `stream_`:

  ```cpp
  void GrpcConnectionHandler::OnSpeechEnd() {
    LOG(INFO) << "Received speech end signal";
    CHECK(feature_pipeline_ != nullptr); // Crashes server with SIGABRT if null (line 52)
    feature_pipeline_->set_input_finished();
    got_end_tag_ = true;
  }

  void GrpcConnectionHandler::operator()() {
    try {
      while (stream_->Read(request_.get())) {
        if (!got_start_tag_) {
          // Never checks request_->has_decode_config()!
          nbest_ = request_->decode_config().nbest_config();
          continuous_decoding_ =
              request_->decode_config().continuous_decoding_config();
          OnSpeechStart(); // Initializes feature_pipeline_ and sets got_start_tag_
        } else {
          OnSpeechData();
        }
      }
      OnSpeechEnd(); // Line 155: unconditionally called even when Read() returned false on iter 0
  ```

* **Impact & Reproducer (Verified on `libgrpc++ 1.72.0`):**
  1. *Empty Stream Crash (`CD-12`):* If a client opens a connection and closes the stream immediately (`WritesDone()`) without sending any messages, `stream_->Read()` returns `false` on iteration 0. `OnSpeechEnd()` runs with `feature_pipeline_ == nullptr`, triggering Google Log's `CHECK` macro and aborting the server process (`exit_code = 3` / `SIGABRT` at line `52`). *(In Dataset 2 `OSS-07`, the unmodified AST checker flags `operator()` at `143:1` as an end-of-function leak rather than at `155:9` because `OnSpeechStart`/`OnSpeechEnd` are not inlined and `operator()` returns `void`.)* WeNet previously resolved an identical bug in their WebSocket server (Issue #813, fixed in PR #911), leaving the gRPC handler unguarded.
  2. *`oneof` Handshake Inversion & `nbest_ <= 0` Beam Bypass (`CD-13`, audited):* Because the checker only validates Level-2 `oneof` rules on outgoing `Write()` calls rather than incoming server `Read()` checks (`recognize_server_dual.session.json` has `S0`..`S3`, with no `S0_WAIT_CONFIG` state), `CD-13` was identified by audit and confirmed at runtime. Sending `audio_data` before `decode_config` silently drops message 1's audio (`accept_calls=1` vs `2`) and overwrites `nbest_` to `0` (`DecodeConfig::default_instance()`). Even on a valid `decode_config`, passing `nbest_config <= 0` (`3B-4`) leaves `nbest_ == 0`. Because `SerializeResult()` (`grpc_server.cc:90–104`) calls `response_->add_nbest()` (incrementing `nbest_size()` to `1..K`) *before* checking `if (response_->nbest_size() == nbest_) break;`, `nbest_ <= 0` disables truncation and emits all internal decoder hypotheses (`K=3`).

---

### 4. BuildGrid BuildBox (`BuildGrid/buildbox`) — [`CD-07`..`CD-09`, `CTL-02`, `INC-01`]
* **Source:** `common/buildboxcommon_grpccasclient.cpp` (`0926670` / `master`), `common/buildboxcommon_grpcretrier.cpp:78–100`, `casd/buildboxcasd_casinstance.cpp:196–200`
* **Root Cause:**
  1. *`~GrpcStagedDirectory` Cleanup Handshake Mismatch (`CD-07`):*
     In `common/buildboxcommon_grpccasclient.cpp` (`1317–1323` at `0926670`, `1349–1355` on `master`), the RAII staged directory destructor notifies `casd`:
     ```cpp
     GrpcCASClient::GrpcStagedDirectory::~GrpcStagedDirectory() {
         d_reader_writer->Write(StageTreeRequest());
         d_reader_writer->WritesDone();
         // Exits without reading server cleanup response or calling Finish()!
     }
     ```
     Upstream MR `!863` (`3400575c`) intentionally kept `~GrpcStagedDirectory()` non-blocking (and `GrpcCASClient::stage` at `L665` constructs `ClientContext` without a deadline), while `buildboxcasd` (`casd/buildboxcasd_localcasinstance.cpp:572–637`) runs `pre_unstage_commands`, `staged_directory.reset()`, and `deleteDirectory()` asynchronously without polling `IsCancelled()`—and only logs cleanup errors (`L604–613, 626–630`) rather than setting `grpc::StatusCode::INTERNAL`. *(Accordingly, the synthetic `Suite 1D` `INTERNAL` server error-loss claim is retracted.)* Nonetheless, omitting `Read(&response)` and `Finish()` violates `protos/build/buildgrid/local_cas.proto:85–101`, fires `RST_STREAM(8)` (`~ClientContext()`), aborts `casd`'s ack `Write(StageTreeResponse())` (`0/20`), skips `POST_RECV_STATUS` (`0/20`), and creates immediate filesystem / `HardLinkStager` (`common/buildboxcommon_hardlinkstager.cpp:103–108`) restage collisions (`20/20` on `local_cas.proto:376–378` empty-dir precondition). Note that in Dataset 2 (`OSS-05`), `grpc_session_check.py` catches `1317:1` (`S4`) alongside 6 collateral errors (`7` total) because `BUILDBOXCOMMON_THROW_EXCEPTION` expands to a nested `CompoundStmt` containing `CXXThrowExpr` whose fallthrough leaves `S6` active across subsequent statements.
  2. *Mid-Stream Exception Leaks in `uploadFdRegion`, `download`, and `fetchStream` (`CD-08`, `CD-09`):*
     `GrpcRetrier::issueRequest()` (`common/buildboxcommon_grpcretrier.cpp:78–100`) executes `d_grpcInvocation(*context)` without a `try/catch`. Inside `uploadFdRegion` (`506–584`: `pread < 0` at `534`, unexpected EOF at `546`) and `download` (`358–431`: `write(fd) < 0` at `381`), local I/O errors throw uncaught exceptions that unwind `ClientContext` (`RST_STREAM(8)`) before `WritesDone()` / `Finish()`, bypassing `POST_RECV_STATUS` (`0/1`). Sibling `fetchStream` (`280–356`, specifically `344–346`) also returns early on `!consumeStatus.ok()` without `reader->Finish()`.
  3. *Missing `return` in `CasInstance::processWriteRequest` (`INC-01`):*
     In `casd/buildboxcasd_casinstance.cpp:196–200`, `grpc::Status(grpc::StatusCode::OUT_OF_RANGE, "`write_offset` is not valid");` is constructed as a discarded temporary without `return` (0 warnings under `g++ -Wall -Wextra`).

---

### 5. Official gRPC Example (`CachingInterceptor`) — [`CD-01`]
* **Source:** `examples/cpp/interceptors/caching_interceptor.h` (lines `39–116`, `keyvaluestore::KeyValueStore::GetValues`) and `examples/cpp/interceptors/server.cc:99`
* **Root Cause:**
  On each cache miss inside `PRE_SEND_MESSAGE` (`83–89`), `CachingInterceptor` issues a synchronous `stream_->Write(req);` and `stream_->Read(&resp);` without checking return values, stores `cached_map_.insert({requested_key, response_})`, never calls `methods->FailHijackedRecvMessage()` in `PRE_RECV_MESSAGE` (`96–100`), omits `#include <iostream>` (`76, 79`), and calls `stream_->WritesDone();` in `PRE_SEND_CLOSE` (`91–94`) without ever calling `stream_->Finish()`:
  ```cpp
  // PRE_SEND_MESSAGE (caching_interceptor.h:83-89):
  stream_->Write(req);
  keyvaluestore::Response resp;
  stream_->Read(&resp);
  response_ = resp.value();
  cached_map_.insert({requested_key, response_}); // Caches "" on server failure!

  // PRE_RECV_MESSAGE (caching_interceptor.h:96-100):
  resp->set_value(response_); // Never calls FailHijackedRecvMessage()!

  // PRE_RECV_STATUS (caching_interceptor.h:101-105):
  auto* status = methods->GetRecvStatus();
  *status = grpc::Status::OK; // Hardcodes OK without calling stream_->Finish()
  ```
* **Impact (Verified on `libgrpc++ 1.72.0`):**
  1. If the upstream server fails (e.g., `INTERNAL` or `CANCELLED`—note upstream `examples/cpp/interceptors/server.cc:99` itself returns `Finish(grpc::Status::CANCELLED)` on normal client EOF `!ok`), `stream_->Read(&resp)` returns `false` leaving `resp.value() == ""`. `CachingInterceptor` serves an empty response (`read_ok=true`, `value=""`), poisons `cached_map_` with `""` for future retries, and masks the failure to `Status::OK`.
  2. Skipping `stream_->Finish()` abandons delayed server completion/trailers via `RST_STREAM(8)` and skips downstream `POST_RECV_STATUS` interceptors. Additionally, because upstream `client.cc` (`ClientCallbackReaderWriterImpl::StartCall()`, `client_callback.h:503`) posts `PRE_RECV_STATUS` eagerly at `StartCall()` (synchronously re-entering `Hijack()` with `PRE_RECV_INITIAL_METADATA`), whereas synchronous `ClientReaderWriter::Finish()` without `WritesDone()` re-enters without `PRE_RECV_INITIAL_METADATA`, a sound fix must synchronize state under `mu_` / `stream_mu_`, distinguish callback vs. sync callers, handle `PRE_SEND_CANCEL` without hanging, and defer `stream_->Finish()` until `PRE_SEND_CLOSE` or stream error.

---

## 3. Upstream Disclosure Reports & Patches

Below are six self-contained upstream disclosure drafts. Every draft pins the audited commit SHA, documents the verified upstream `main`/`master` HEAD SHA (checked `2026-12-12`), cites exact current line numbers, provides minimal reproduction steps, states accurate non-exaggerated impact, and embeds a unified diff verified cleanly via `git apply --check` against upstream `main`/`master`.

---

### Disclosure 1: Apache Arrow (`apache/arrow`) — [`CD-02`..`CD-05`] *(with defensive note for `CD-06`)*
* **Target Repository:** [github.com/apache/arrow](https://github.com/apache/arrow) (`https://github.com/apache/arrow/issues`)
* **Audited Commit SHA:** `fb767a7cae8a52bd52166628b73353d3d85ca88f`
* **Verified Upstream `main` SHA:** `d74964a344af7891ae101f756633555f161d4b42` (`2026-12-12`, post-`GH-49818` `14daca685e` introducing `GrpcClientHandshakeStream`)
* **Title:** `[C++][FlightRPC] ListFlights, ListActions, and AuthenticateInternal skip stream->Finish() on early returns, bypassing ClientMiddleware::CallCompleted`
* **Labels:** `Component: FlightRPC`, `Component: C++`
* **Report Body:**
  > In `cpp/src/arrow/flight/transport/grpc/grpc_client.cc` (`main` @ `d74964a3`), three client methods manage raw gRPC streams directly instead of using `GrpcResultStream` (`496–559`, whose destructor calls `TryCancel()` and `Finish()`):
  >
  > 1. **`GrpcClientImpl::ListFlights` (`main:920–942`, audited `fb767a7:892–914`):**
  >    - Line `935` (`RETURN_NOT_OK(internal::FromProto(pb_info, &info_data))`) returns immediately if `FlightInfo` deserialization fails (e.g., `FlightDescriptor::UNKNOWN` or an invalid `Location` URI) without calling `stream->Finish()` (`CD-02`).
  >    - Lines `938–939` (`if (options.stop_token.IsStopRequested()) rpc.context.TryCancel(); RETURN_NOT_OK(options.stop_token.Poll());`) cancel the `ClientContext` and return without calling `stream->Finish()` (`CD-03`).
  > 2. **`GrpcClientImpl::ListActions` (`main:951–969`, audited `fb767a7:923–941`):**
  >    - Lines `966–967` similarly call `rpc.context.TryCancel()` and `RETURN_NOT_OK(options.stop_token.Poll())` without `stream->Finish()` (`CD-04`). *(Note: `FromProto(pb::ActionType, ...)` at line `963` currently returns `Status::OK()` unconditionally.)*
  > 3. **`GrpcClientImpl::AuthenticateInternal` (`main:1095–1121`, audited `fb767a7:1067–1091`):**
  >    - Line `1100` (`RETURN_NOT_OK(auth_handler_->Authenticate(&outgoing, &incoming))`) returns early if the auth handler rejects a challenge after reading/writing without calling `stream.Finish()` (`CD-05`). *(Secondary defensive hardening note: lines `1108–1111`, `if (!finished_writes)`, also omit `stream.Finish()` syntactically if `WritesDone()` ever returns `false`, though `WritesDone()` returned `true` in all our HTTP/2 loopback runs.)*
  >
  > **Impact:** Although `~ClientContext()` still cancels and reclaims the underlying C-core HTTP/2 stream (`RST_STREAM`), omitting `stream->Finish()`—even when `rpc.context.TryCancel()` was already called—prevents gRPC core from initiating `RECV_STATUS_ON_CLIENT`. As a result, `InterceptionHookPoints::POST_RECV_STATUS` never fires, registered `ClientMiddleware::CallCompleted(status)` and `ReceivedHeaders(...)` callbacks are silently skipped (leaking telemetry/tracing spans), and server trailing status/metadata are discarded.
* **Minimal Reproduction:**
  - Local `libgrpc++ 1.72.0` loopback harness:
    ```powershell
    powershell -NoProfile -ExecutionPolicy Bypass -File .\reproductions\arrow-flight\build_and_run.ps1
    ```
    (`T1b`/`T1c` malformed `FlightInfo`, `T2a`/`T2b`/`T3b` `StopToken` cancellation, and `T4b_handler_reject` auth error all record `POST_RECV_STATUS=0, CallCompleted=0`; `T5a`–`T5c` verify `POST_RECV_STATUS=1, CallCompleted=1`.)
  - Upstream C++ Flight test equivalent: register a `ClientMiddleware` that tracks `CallCompleted()` invocations, return a `FlightInfo` with `FlightDescriptor::UNKNOWN` or cancel `FlightCallOptions::stop_token` during `ListFlights`/`ListActions`, or fail `ClientAuthHandler::Authenticate()` after initial handshake read, and assert `CallCompleted()` is invoked.
* **Proposed Patch (`git apply --check` exit `0` vs `main` `d74964a3`):**
  ```diff
  diff --git a/cpp/src/arrow/flight/transport/grpc/grpc_client.cc b/cpp/src/arrow/flight/transport/grpc/grpc_client.cc
  index 5f2a2aa..36edc3b 100644
  --- a/cpp/src/arrow/flight/transport/grpc/grpc_client.cc
  +++ b/cpp/src/arrow/flight/transport/grpc/grpc_client.cc
  @@ -932,12 +932,19 @@ class GrpcClientImpl : public internal::ClientTransport {
       pb::FlightInfo pb_info;
       while (!options.stop_token.IsStopRequested() && stream->Read(&pb_info)) {
         FlightInfo::Data info_data;
  -      RETURN_NOT_OK(internal::FromProto(pb_info, &info_data));
  +      auto status = internal::FromProto(pb_info, &info_data);
  +      if (!status.ok()) {
  +        rpc.context.TryCancel();
  +        ARROW_UNUSED(FromGrpcStatus(stream->Finish(), &rpc.context));
  +        return status;
  +      }
         flights.emplace_back(std::move(info_data));
       }
  -    if (options.stop_token.IsStopRequested()) rpc.context.TryCancel();
  -    RETURN_NOT_OK(options.stop_token.Poll());
  +    if (options.stop_token.IsStopRequested()) {
  +      rpc.context.TryCancel();
  +      ARROW_UNUSED(FromGrpcStatus(stream->Finish(), &rpc.context));
  +      return options.stop_token.Poll();
  +    }
       listing->reset(new SimpleFlightListing(std::move(flights)));
       return FromGrpcStatus(stream->Finish(), &rpc.context);
     }
  @@ -963,8 +970,11 @@ class GrpcClientImpl : public internal::ClientTransport {
         RETURN_NOT_OK(internal::FromProto(pb_type, &type));
         types->emplace_back(std::move(type));
       }
  -    if (options.stop_token.IsStopRequested()) rpc.context.TryCancel();
  -    RETURN_NOT_OK(options.stop_token.Poll());
  +    if (options.stop_token.IsStopRequested()) {
  +      rpc.context.TryCancel();
  +      ARROW_UNUSED(FromGrpcStatus(stream->Finish(), &rpc.context));
  +      return options.stop_token.Poll();
  +    }
       return FromGrpcStatus(stream->Finish(), &rpc.context);
     }
   
  @@ -1097,7 +1107,13 @@ class GrpcClientImpl : public internal::ClientTransport {
       if (auth_handler_) {
         GrpcClientAuthSender outgoing{&stream};
         GrpcClientAuthReader incoming{&stream};
  -      RETURN_NOT_OK(auth_handler_->Authenticate(&outgoing, &incoming));
  +      auto status = auth_handler_->Authenticate(&outgoing, &incoming);
  +      if (!status.ok()) {
  +        if (!stream.finished()) {
  +          rpc.context.TryCancel();
  +          ARROW_UNUSED(FromGrpcStatus(stream.Finish(), &rpc.context));
  +        }
  +        return status;
  +      }
       }
       // The server may have finished the handshake while authenticating
       if (stream.finished()) {
  ```

---

### Disclosure 2: Triton Inference Server C++ Client (`triton-inference-server/client`) — [`CD-10`, `CD-11`, `INC-02`, `INC-03`]
* **Target Repository:** [github.com/triton-inference-server/client](https://github.com/triton-inference-server/client) (`https://github.com/triton-inference-server/client/issues`)
* **Audited Commit SHA:** `13095d26b544a814d2b07f923d52e3d12eb859fa`
* **Verified Upstream `main` SHA:** `169598b92526b22570f9f0fd14b6376d0172f50a` (`2026-12-12`; `grpc_client.h` and `grpc_client.cc` lines unchanged)
* **Title:** `[Bug]: InferenceServerGrpcClient::AsyncStreamInfer lacks active-stream guard and StopStream fails to reset stream state or drain RequestTimers`
* **Report Body:**
  > We observed four interrelated lifecycle and telemetry issues in `src/c++/library/grpc_client.h` (`671–677`) and `src/c++/library/grpc_client.cc` (`1401–1461`, `1734`, `1737–1745`):
  >
  > 1. **Missing defensive active-stream guard in `AsyncStreamInfer()` (`grpc_client.cc:1422–1461`, `CD-10`):** Although `grpc_client.h:633–634` documents that `StartStream()` must be called before `AsyncStreamInfer()`, unlike sibling methods (`StartStream` at `1360`/`1367` and `StopStream` at `1404`), `AsyncStreamInfer()` performs no validation on `grpc_stream_` or `stream_worker_.joinable()`. Calling it prior to `StartStream()` dereferences a null `grpc_stream_` at line `1447` (`0xC0000005` / `SIGSEGV`).
  > 2. **Uninitialized `enable_stream_stats_` (`grpc_client.h:674`, `grpc_client.cc:1737–1745`, `INC-02`):** `bool enable_stream_stats_;` has no default member initializer and is omitted from the constructor initializer list (`-Weffc++` warning at `1737:1`), causing UB if `AsyncStreamInfer()` reads `enable_stream_stats_` before `StartStream()` initializes it.
  > 3. **Post-`StopStream()` reuse and `RequestTimers` skew (`grpc_client.cc:1401–1420, 1443–1460`, `CD-11`):** `StopStream(bool cancel_requests)` joins `stream_worker_` (which calls `grpc_stream_->Finish()` at line `1734`), but never resets `grpc_stream_` or sets `enable_stream_stats_ = false`. Subsequent `AsyncStreamInfer()` calls push a phantom `RequestTimers` entry onto `ongoing_stream_request_timers_` at line `1445` *before* `grpc_stream_->Write(infer_request_)` returns `false` (`"Stream has been closed."`) and never pop it, permanently skewing latency telemetry (`89.5 ms`–`122.9 ms` observed in Session 2) on a subsequent `StartStream()`.
  > 4. **Orphaned timers on `StopStream(true)` mid-flight cancel (`INC-03`):** When a request is in flight and `StopStream(/*cancel_requests=*/true)` cancels the stream, `AsyncStreamTransfer()` exits without popping `ongoing_stream_request_timers_`. A subsequent `StartStream()` session inherits the orphaned timer (`290.14 ms` skew observed). Upstream `grpc_cancellation_test.cc` masks this because it passes `enable_stats=false` to `StartStream()` despite `StartStream()`'s default `enable_stats = true`.
  >
  > **Note on mid-stream `Write() == false` bounding:** `AsyncStreamInfer()` pushes `timer` before `Write()` to avoid racing a fast response on `stream_worker_`. Because `ongoing_stream_request_timers_` is a FIFO `std::queue` in `grpc_client.h`, popping front on mid-stream `!ok` would evict an earlier in-flight request's timer, and changing `std::queue` to `std::deque` alters the header ABI. Draining `ongoing_stream_request_timers_` under `stream_mutex_` inside `StopStream()` (which precedes any new `StartStream()`) cleanly bounds both `INC-03` and mid-stream `Write() == false` timers.
* **Minimal Reproduction:**
  - Local direct-upstream compilation harness (`13095d2` + `libgrpc++ 1.72.0`):
    ```powershell
    powershell -NoProfile -ExecutionPolicy Bypass -File .\reproductions\triton-client\build_and_run.ps1
    ```
    (`Part A` reproduces `2a_zero`/`2a_aa` `0xC0000005` at `1447`, `2b_after_stop` `"Stream has been closed."` + `s2_delta_ms=89.5126`, `2b_cancel_after_stop` `s2_delta_ms=122.884`, and `2d_inflight_cancel` `s2_delta_ms=290.14`; `Part B` applies `triton_client_fix.patch` and passes all 7 modes with `ExitCode: 0`.)
* **Proposed Patch (`reproductions/triton-client/triton_client_fix.patch`, `git apply --check` exit `0` vs `13095d2` and `main` `169598b9`):**
  ```diff
  diff --git a/src/c++/library/grpc_client.h b/src/c++/library/grpc_client.h
  index 50a3bcd..5b2db17 100644
  --- a/src/c++/library/grpc_client.h
  +++ b/src/c++/library/grpc_client.h
  @@ -671,7 +671,7 @@ class InferenceServerGrpcClient : public InferenceServerClient {
         grpc_stream_;
     grpc::ClientContext grpc_context_;
   
  -  bool enable_stream_stats_;
  +  bool enable_stream_stats_{false};
     std::queue<std::unique_ptr<RequestTimers>> ongoing_stream_request_timers_;
     std::mutex stream_mutex_;
     std::atomic<bool> stream_cancel_requested_{false};
  diff --git a/src/c++/library/grpc_client.cc b/src/c++/library/grpc_client.cc
  index 6ff4167..af439bf 100644
  --- a/src/c++/library/grpc_client.cc
  +++ b/src/c++/library/grpc_client.cc
  @@ -1410,6 +1410,14 @@ InferenceServerGrpcClient::StopStream(bool cancel_requests)
       }
       // The reader thread drains the stream and completes the RPC (Finish).
       stream_worker_.join();
  +    grpc_stream_.reset();
  +    enable_stream_stats_ = false;
  +    {
  +      std::lock_guard<std::mutex> lock(stream_mutex_);
  +      while (!ongoing_stream_request_timers_.empty()) {
  +        ongoing_stream_request_timers_.pop();
  +      }
  +    }
       stream_cancel_requested_.store(false, std::memory_order_release);
       if (verbose_) {
         std::cout << "Stopped stream..." << std::endl;
  @@ -1424,6 +1432,10 @@ InferenceServerGrpcClient::AsyncStreamInfer(
       const InferOptions& options, const std::vector<InferInput*>& inputs,
       const std::vector<const InferRequestedOutput*>& outputs)
   {
  +  if (!grpc_stream_ || !stream_worker_.joinable()) {
  +    return Error(
  +        "Stream is not active; call StartStream() before AsyncStreamInfer().");
  +  }
     std::unique_ptr<RequestTimers> timer;
     if (enable_stream_stats_) {
       timer.reset(new RequestTimers());
  ```

---

### Disclosure 3: WeNet ASR Server (`wenet-e2e/wenet`) — [`CD-12`, `CD-13`]
* **Target Repository:** [github.com/wenet-e2e/wenet](https://github.com/wenet-e2e/wenet) (`https://github.com/wenet-e2e/wenet/issues`)
* **Audited Commit SHA:** `d17059667d6afe0680d19b3a4948ab825ef25105`
* **Verified Upstream `main` SHA:** `180caeef2b771a696f163ea95f3087cd6af299af` (`2026-12-12`; `runtime/core/grpc/grpc_server.cc` is byte-identical to `d1705966`)
* **Title:** `[gRPC Runtime] Guard OnSpeechEnd() on empty client stream, require decode_config on first Recognize frame, and clamp nbest_ <= 0`
* **Report Body:**
  > In `runtime/core/grpc/grpc_server.cc` (`main` @ `180caeef`), `GrpcConnectionHandler::operator()` (`143–163`) and `OnSpeechEnd()` (`50–55`) have two protocol-handling defects:
  >
  > 1. **Empty-stream process abort (`CD-12`, `grpc_server.cc:155 -> 52`):** If a client opens a `Recognize` stream and immediately calls `WritesDone()` or disconnects without sending any messages, `stream_->Read(request_.get())` returns `false` on iteration 0. `got_start_tag_` remains `false` and `feature_pipeline_` remains `nullptr`, yet `operator()` unconditionally calls `OnSpeechEnd()`, hitting `CHECK(feature_pipeline_ != nullptr)` at line `52` and aborting the server process (`SIGABRT` / `exit_code=3`). An identical bug was previously fixed for the WebSocket server in Issue #813 / PR #911, leaving the gRPC handler unguarded.
  > 2. **Missing `has_decode_config()` validation and `nbest_ <= 0` beam-limit bypass (`CD-13`, `grpc_server.cc:146–150, 90–104`):** `operator()` treats the first received `Request` as carrying `decode_config` without checking `request_->has_decode_config()`. If a client sends `audio_data` before `decode_config`, message 1's audio payload is silently dropped, `request_->decode_config()` returns `DecodeConfig::default_instance()` (`nbest_config() == 0`), and `nbest_` is overwritten to `0`. Even when `has_decode_config()` is true, sending `nbest_config <= 0` (the proto3 default `0`) leaves `nbest_ <= 0`. Because `SerializeResult()` (`90–104`) calls `response_->add_nbest()` (incrementing `nbest_size()` to `1..K`) *before* `if (response_->nbest_size() == nbest_) break;`, `nbest_ <= 0` bypasses truncation and emits all decoder hypotheses (`K=3` in our harness).
  >
  > The patch below guards `OnSpeechEnd()` directly (matching PR #911) and at the call site, rejects an initial message lacking `has_decode_config()` with `Response::failed` (using lowercase `wenet.proto:53` enum), and clamps `nbest_ <= 0` to `1`.
* **Minimal Reproduction:**
  - Local direct-upstream compilation harness (`d1705966` + `libgrpc++ 1.72.0`):
    ```powershell
    powershell -NoProfile -ExecutionPolicy Bypass -File .\reproductions\wenet-asr\build_and_run.ps1
    ```
    (`Test 3A` aborts unpatched server with `exit_code=3` at `grpc_server.cc:52`; `3B-1/3B-3` drop audio and emit `nbest_size=3`; `3B-4` with `decode_config{nbest=0}` emits `nbest_size=3`; `Test 3D` applies `wenet_server_fix.patch` and passes `3A`, `3B-1..4` with `nbest_size=1`, and `3C` `25/25` + `10/10`.)
* **Proposed Patch (`reproductions/wenet-asr/wenet_server_fix.patch`, verified on `d1705966` and `main` `180caeef`):**
  ```diff
  diff --git a/runtime/core/grpc/grpc_server.cc b/runtime/core/grpc/grpc_server.cc
  index 26268bc..c7c27a5 100644
  --- a/runtime/core/grpc/grpc_server.cc
  +++ b/runtime/core/grpc/grpc_server.cc
  @@ -50,6 +50,8 @@ void GrpcConnectionHandler::OnSpeechStart() {
   void GrpcConnectionHandler::OnSpeechEnd() {
     LOG(INFO) << "Received speech end signal";
  -  CHECK(feature_pipeline_ != nullptr);
  +  if (feature_pipeline_ == nullptr) {
  +    return;
  +  }
     feature_pipeline_->set_input_finished();
     got_end_tag_ = true;
   }
  @@ -144,15 +146,27 @@ void GrpcConnectionHandler::operator()() {
     try {
       while (stream_->Read(request_.get())) {
         if (!got_start_tag_) {
  +        if (!request_->has_decode_config()) {
  +          LOG(WARNING)
  +              << "First message on Recognize stream must contain decode_config";
  +          response_->set_status(Response::failed);
  +          stream_->Write(*response_);
  +          return;
  +        }
           nbest_ = request_->decode_config().nbest_config();
  +        if (nbest_ <= 0) {
  +          nbest_ = 1;
  +        }
           continuous_decoding_ =
               request_->decode_config().continuous_decoding_config();
           OnSpeechStart();
         } else {
           OnSpeechData();
         }
       }
  -    OnSpeechEnd();
  +    if (got_start_tag_ && feature_pipeline_ != nullptr) {
  +      OnSpeechEnd();
  +    }
       LOG(INFO) << "Read all pcm data, wait for decoding thread";
       if (decode_thread_ != nullptr) {
         decode_thread_->join();
  ```

---

### Disclosure 4: BuildGrid BuildBox (`BuildGrid/buildbox`) — [`CD-07`, `CD-08`, `CD-09`]
* **Target Repository:** [gitlab.com/BuildGrid/buildbox/buildbox](https://gitlab.com/BuildGrid/buildbox/buildbox) (`https://gitlab.com/BuildGrid/buildbox/buildbox/-/issues`)
* **Audited Commit SHA:** `092667095cbb544a3b9314b20f9f9776598e1ee0` (tag `1.4.28`)
* **Verified Upstream `master` SHA:** `b8eba1e0817abe9b14e6977123a6bfd70a19bd60` (`2026-12-12`)
* **Title:** `[common] Fix StageTree cleanup handshake opt-in / restage race and ByteStream exception-unwinding Finish() leaks`
* **Report Body:**
  > In `common/buildboxcommon_grpccasclient.cpp`, we identified two distinct gRPC stream lifecycle issues against `local_cas.proto` and `libgrpc++`:
  >
  > 1. **`GrpcStagedDirectory::~GrpcStagedDirectory()` vs. `local_cas.proto` & immediate restage (`master:1349–1355`, `0926670:1317–1323`, `CD-07`):**
  >    `~GrpcStagedDirectory()` writes an empty `StageTreeRequest` and calls `WritesDone()`, then immediately destroys `d_reader_writer` and `d_context` without calling `Read(&cleanup_response)` or `Finish()`. We recognize that MR `!863` (`3400575c`) intentionally kept `~GrpcStagedDirectory()` non-blocking so runner/worker teardown does not stall (and `buildboxcasd` at `casd/buildboxcasd_localcasinstance.cpp:572–637` ignores `IsCancelled()` so directory deletion still runs asynchronously, logging cleanup errors at `L604–613, 626–630`), and that `GrpcCASClient::stage` (`L665`) constructs `ClientContext` without a deadline so an unconditional blocking `Read()`/`Finish()` in the destructor would risk hanging teardown.
  >    However, omitting the second `Read()` + `Finish()` still creates three concrete mismatches: (a) it violates `protos/build/buildgrid/local_cas.proto:85–101` (which specifies *"The server will send an additional response after cleanup is complete"*, followed by `casd/test/fixtures/buildboxcasd_localcasservice.h:1029–1035` and `casd/benchmark/local_benchmark.cpp:191–196`); (b) `~ClientContext()` sends `RST_STREAM(8)`, causing `casd`'s ack `stream->Write(StageTreeResponse())` (`L634`) to fail and bypassing client `POST_RECV_STATUS` interceptors; and (c) returning before asynchronous `pre_unstage_commands` and `deleteDirectory()` finish causes immediate `HardLinkStager::stage()` (`common/buildboxcommon_hardlinkstager.cpp:103–108`) collisions (`std::invalid_argument` on non-empty explicit `path` per `local_cas.proto:376–378`). Rather than unconditionally blocking inside `~GrpcStagedDirectory()`, we propose adding an opt-in `waitForCleanup()` method on `CASClient::StagedDirectory` / `GrpcStagedDirectory` (preserving MR `!863`'s non-blocking default destructor when not invoked, or optionally pairing with a bounded deadline).
  > 2. **Exception-unwinding `Finish()` omissions in `uploadFdRegion`, `download`, and `fetchStream` (`CD-08`, `CD-09`):**
  >    `GrpcRetrier::issueRequest()` (`common/buildboxcommon_grpcretrier.cpp:78–100`) constructs a fresh `grpc::ClientContext` per attempt and invokes `d_grpcInvocation(*context)` without `try/catch`. In `uploadFdRegion()` (`506–584`: `pread < 0` at `534`, unexpected EOF at `546`) and `download()` (`358–431`: `write(fd) < 0` at `381`), local I/O errors throw uncaught exceptions that unwind `ClientContext` (`RST_STREAM(8)`) without calling `Finish()`, bypassing `POST_RECV_STATUS` interceptors. Sibling `fetchStream()` (`344–346`) similarly returns early on `!consumeStatus.ok()` without calling `reader->Finish()`. Installing a `noexcept` RAII `StreamFinishGuard` (calling `TryCancel()` + `Finish()` on abnormal exit, dismissed before normal `WritesDone()`/`Finish()`) is completely safe with `GrpcRetrier` because each retry attempt allocates a new `ClientContext`.
* **Minimal Reproduction:**
  - Local `libgrpc++ 1.72.0` loopback harness:
    ```powershell
    powershell -NoProfile -ExecutionPolicy Bypass -File .\reproductions\buildbox-cas\build_and_run.ps1
    ```
    (`Suite 1A`/`1B`/`1B-Restage` reproduce `20/20` `RST_STREAM(8)` ack failures, `20/20` non-empty dir races, `20/20` restage collisions, `0/20` `POST_RECV_STATUS`; `Suite 1C`/`1C-Restage` show `0/20` collisions and `20/20` `Finish().ok()`; `Suite 2A`/`2B` reproduce uncaught exception teardown `POST_RECV_STATUS=0/1` vs `1/1` with RAII `TryCancel()+Finish()`.)
* **Proposed Patch (`git apply --check` exit `0` vs `master` `b8eba1e0`):**
  ```diff
  diff --git a/common/buildboxcommon_casclient.h b/common/buildboxcommon_casclient.h
  index d39a0f2..81431b0 100644
  --- a/common/buildboxcommon_casclient.h
  +++ b/common/buildboxcommon_casclient.h
  @@ -461,6 +461,7 @@ class CASClient {
           explicit StagedDirectory(const std::string &path) : d_path(path) {}
           virtual ~StagedDirectory() = default;
           inline std::string path() const { return d_path; }
  +        virtual void waitForCleanup() {}
   
         private:
           const std::string d_path;
  diff --git a/common/buildboxcommon_grpccasclient.cpp b/common/buildboxcommon_grpccasclient.cpp
  index 5d0ebfc..8d682ba 100644
  --- a/common/buildboxcommon_grpccasclient.cpp
  +++ b/common/buildboxcommon_grpccasclient.cpp
  @@ -57,6 +57,34 @@
   
   namespace buildboxcommon {
   
  +namespace {
  +template <typename StreamPtr>
  +class StreamFinishGuard {
  +  public:
  +    StreamFinishGuard(grpc::ClientContext &context, StreamPtr &stream)
  +        : d_context(context), d_stream(stream)
  +    {
  +    }
  +    ~StreamFinishGuard() noexcept
  +    {
  +        if (!d_dismissed && d_stream) {
  +            try {
  +                d_context.TryCancel();
  +                d_stream->Finish();
  +            }
  +            catch (...) {
  +            }
  +        }
  +    }
  +    void dismiss() noexcept { d_dismissed = true; }
  +
  +  private:
  +    grpc::ClientContext &d_context;
  +    StreamPtr &d_stream;
  +    bool d_dismissed = false;
  +};
  +} // namespace
  +
   const std::string GrpcCASClient::s_verifiedByBuildboxHeader =
       "verified-by-buildbox";
   
  @@ -336,17 +364,22 @@ void GrpcCASClient::fetchStream(const Digest &digest,
           }
   
           auto reader = this->d_bytestreamClient->Read(&context, request);
  +        StreamFinishGuard guard(context, reader);
           size_t currentStartOffset = offset;
   
           ReadResponse response;
           while (reader->Read(&response)) {
               auto consumeStatus = streamConsumer(response, currentStartOffset);
               if (!consumeStatus.ok()) {
  +                guard.dismiss();
  +                context.TryCancel();
  +                reader->Finish();
                   return consumeStatus;
               }
               currentStartOffset += response.data().size();
           }
   
  +        guard.dismiss();
           grpc::Status read_status = reader->Finish();
           return read_status;
       };
  @@ -369,6 +402,7 @@ void GrpcCASClient::download(int fd, const Digest &digest)
           request.set_read_offset(bytesDownloaded);
   
           auto reader = this->d_bytestreamClient->Read(&context, request);
  +        StreamFinishGuard guard(context, reader);
   
           ReadResponse response;
           while (reader->Read(&response)) {
  @@ -392,6 +426,7 @@ void GrpcCASClient::download(int fd, const Digest &digest)
               bytesDownloaded += static_cast<int64_t>(data.size());
           }
   
  +        guard.dismiss();
           auto read_status = reader->Finish();
           if (read_status.ok()) {
               struct stat st{};
  @@ -514,6 +549,7 @@ void GrpcCASClient::uploadFdRegion(int fd, const Digest &digest,
       WriteResponse response;
       auto uploadLambda = [&](grpc::ClientContext &context) {
           auto writer = this->d_bytestreamClient->Write(&context, &response);
  +        StreamFinishGuard guard(context, writer);
   
           // Bytestream write offset within this blob (from 0); the file is read
           // at fileReadOffset + this, so a region inside a larger file uploads
  @@ -561,6 +597,7 @@ void GrpcCASClient::uploadFdRegion(int fd, const Digest &digest,
               chunkRelativeOffset += bytesRead;
           }
   
  +        guard.dismiss();
           writer->WritesDone();
           auto status = writer->Finish();
           if (status.ok()) {
  @@ -1346,8 +1383,25 @@ GrpcCASClient::GrpcStagedDirectory::GrpcStagedDirectory(
   {
   }
   
  +void GrpcCASClient::GrpcStagedDirectory::waitForCleanup()
  +{
  +    if (d_cleanedUp) {
  +        return;
  +    }
  +    d_cleanedUp = true;
  +    if (d_reader_writer->Write(StageTreeRequest())) {
  +        d_reader_writer->WritesDone();
  +        StageTreeResponse cleanup_response;
  +        d_reader_writer->Read(&cleanup_response);
  +    }
  +    d_reader_writer->Finish();
  +}
  +
   GrpcCASClient::GrpcStagedDirectory::~GrpcStagedDirectory()
   {
  +    if (d_cleanedUp) {
  +        return;
  +    }
       // According to the LocalCAS spec., an empty request tells the
       // server to clean up.
       d_reader_writer->Write(StageTreeRequest());
  diff --git a/common/buildboxcommon_grpccasclient.h b/common/buildboxcommon_grpccasclient.h
  index 3aaba30..3b4cb3e 100644
  --- a/common/buildboxcommon_grpccasclient.h
  +++ b/common/buildboxcommon_grpccasclient.h
  @@ -110,6 +110,7 @@ class GrpcCASClient : public CASClient {
               const std::string &path);
   
           ~GrpcStagedDirectory();
  +        void waitForCleanup() override;
   
           // Do now allow making copies:
           GrpcStagedDirectory(const GrpcStagedDirectory &) = delete;
  @@ -122,6 +123,7 @@ class GrpcCASClient : public CASClient {
           const std::shared_ptr<grpc::ClientReaderWriterInterface<
               StageTreeRequest, StageTreeResponse>>
               d_reader_writer;
  +        bool d_cleanedUp = false;
       };
   
       /**
  ```

---

### Disclosure 5: gRPC Examples (`grpc/grpc`) — [`CD-01`]
* **Target Repository:** [github.com/grpc/grpc](https://github.com/grpc/grpc) (`https://github.com/grpc/grpc/issues`)
* **Audited Commit SHA:** `30d65f9e86ca605e8cad30989e1e095c5fa4327e`
* **Verified Upstream `master` SHA:** `a66f308f0be41af5a918cf8af24d31d46b2c12ef` (`2026-12-12`; `caching_interceptor.h` and `server.cc` are byte-identical to `30d65f9e86`)
* **Title:** `[C++ Example] CachingInterceptor omits stream_->Finish(), masks server errors as OK, poisons cache on failed Read(), and server.cc returns CANCELLED on normal EOF`
* **Report Body:**
  > In `examples/cpp/interceptors/caching_interceptor.h` (`39–116`, `keyvaluestore::KeyValueStore::GetValues`), `CachingInterceptor::Intercept()` has four defects:
  >
  > 1. **Unchecked `Write()`/`Read()` and cache poisoning (`83–89, 96–100`):** On a cache miss inside `PRE_SEND_MESSAGE`, it ignores `stream_->Write(req)` and `stream_->Read(&resp)` return values, inserts `""` into `cached_map_` when `Read()` fails, and never calls `FailHijackedRecvMessage()` in `PRE_RECV_MESSAGE`.
  > 2. **Missing `stream_->Finish()` and `OK` masking (`101–105`):** Inside `PRE_RECV_STATUS`, it never calls `stream_->Finish()` and unconditionally sets `*status = grpc::Status::OK`, masking server errors, aborting delayed server completion/trailers via `RST_STREAM(8)`, and skipping downstream `POST_RECV_STATUS` interceptors.
  > 3. **Missing `#include <iostream>` (`76, 79`):** Uses `std::cout`/`std::endl` without `#include <iostream>`.
  > 4. **Companion `examples/cpp/interceptors/server.cc:99` EOF status:** When `!ok` (normal client `WritesDone()` EOF), `server.cc:99` calls `Finish(grpc::Status::CANCELLED)` instead of `Finish(grpc::Status::OK)`. Previously masked by `CachingInterceptor`, fixing `CachingInterceptor` to propagate the real `stream_->Finish()` status causes `client.cc` to report `1: \nRPC failed` unless `server.cc:99` is also updated to `grpc::Status::OK`.
  >
  > **Important `ClientBidiReactor` vs. sync `ClientReaderWriter` nuance:** Upstream `examples/cpp/interceptors/client.cc` uses `grpc::ClientBidiReactor`, whose `StartCall()` (`grpcpp/support/client_callback.h:503`) eagerly submits `finish_ops_` (`PRE_RECV_STATUS`) before `StartWritesDone()` (`PRE_SEND_CLOSE`) and synchronously re-enters `Hijack()` with `PRE_RECV_INITIAL_METADATA`. The patch below protects shared state under `mu_` and `stream_` under `stream_mu_`, distinguishes callback reactors from synchronous `ClientReaderWriter::Finish()` without `WritesDone()` (no deadlock), handles `PRE_SEND_CANCEL` without hanging, and defers `PRE_RECV_STATUS` until `PRE_SEND_CLOSE` or stream error.
* **Minimal Reproduction:**
  - Local direct-upstream compilation harness (`30d65f9e86` + `libgrpc++ 1.72.0`):
    ```powershell
    powershell -NoProfile -ExecutionPolicy Bypass -File .\reproductions\grpc-interceptor\build_and_run.ps1
    ```
    (`T0b` demonstrates `server.cc:99` `CANCELLED` masking; `T1`–`T4` reproduce cache poisoning and `INTERNAL` masking to `OK`; `T5`–`T7` reproduce `RST_STREAM(8)`, dropped `x-server-commit` trailer, and `POST_RECV_STATUS=0`; `T8a`–`T9c` verify `ClientBidiReactor` cancel and sync no-`WritesDone` paths on the patched interceptor with `assertions_failed=0`.)
* **Proposed Patch (`git apply --check` exit `0` vs `30d65f9e86` and `master` `a66f308f`):**
  ```diff
  --- a/examples/cpp/interceptors/caching_interceptor.h
  +++ b/examples/cpp/interceptors/caching_interceptor.h
  @@ -18,7 +18,12 @@
   
   #include <grpcpp/support/client_interceptor.h>
   
  +#include <iostream>
   #include <map>
  +#include <memory>
  +#include <mutex>
  +#include <string>
  +#include <utility>
   
   #include "absl/log/check.h"
   
  @@ -34,20 +39,91 @@
   // Only if the key is not found in the cache do we make a request.
   class CachingInterceptor : public grpc::experimental::Interceptor {
    public:
  -  CachingInterceptor(grpc::experimental::ClientRpcInfo* info) {}
  +  CachingInterceptor(grpc::experimental::ClientRpcInfo* /*info*/) {}
   
     void Intercept(
         ::grpc::experimental::InterceptorBatchMethods* methods) override {
  +    if (methods->QueryInterceptionHookPoint(
  +            grpc::experimental::InterceptionHookPoints::PRE_SEND_CANCEL)) {
  +      context_.TryCancel();
  +      bool has_stream = false;
  +      bool already_finished = false;
  +      {
  +        std::lock_guard<std::mutex> lock(mu_);
  +        cancelled_ = true;
  +        stream_failed_ = true;
  +        last_read_failed_ = true;
  +        has_stream = (stream_ != nullptr);
  +        already_finished = finished_;
  +        if (!has_stream && !already_finished) {
  +          finished_ = true;
  +          status_ = grpc::Status::CANCELLED;
  +        }
  +      }
  +      if (has_stream && !already_finished) {
  +        FinalizeBackingStream(/*need_writes_done=*/false);
  +      }
  +      FlushDeferredRecvStatus();
  +      return;
  +    }
  +
  +    {
  +      std::lock_guard<std::mutex> lock(mu_);
  +      if (awaiting_hijack_reentry_) {
  +        awaiting_hijack_reentry_ = false;
  +        if (methods->QueryInterceptionHookPoint(
  +                grpc::experimental::InterceptionHookPoints::
  +                    PRE_RECV_INITIAL_METADATA)) {
  +          // Callback reactors (ClientCallbackReaderWriterImpl::StartCall)
  +          // bundle SendInitialMetadata + RecvInitialMetadata in start_ops_,
  +          // so Hijack() re-enters with PRE_RECV_INITIAL_METADATA and
  +          // StartCall() eagerly submits finish_ops_ (PRE_RECV_STATUS).
  +          // Sync ClientReaderWriter only sends SendInitialMetadata in its
  +          // constructor, so Hijack() re-enters without
  +          // PRE_RECV_INITIAL_METADATA.
  +          is_callback_reactor_ = true;
  +        }
  +      }
  +    }
  +
       bool hijack = false;
  +    bool defer_proceed = false;
  +
       if (methods->QueryInterceptionHookPoint(
               grpc::experimental::InterceptionHookPoints::
                   PRE_SEND_INITIAL_METADATA)) {
         // Hijack all calls
         hijack = true;
  -      // Create a stream on which this interceptor can make requests
  -      stub_ = keyvaluestore::KeyValueStore::NewStub(
  -          methods->GetInterceptedChannel());
  -      stream_ = stub_->GetValues(&context_);
  +      bool already_cancelled = false;
  +      {
  +        std::lock_guard<std::mutex> lock(mu_);
  +        already_cancelled = cancelled_;
  +      }
  +      if (!already_cancelled) {
  +        // Create a stream on which this interceptor can make requests
  +        auto stub = keyvaluestore::KeyValueStore::NewStub(
  +            methods->GetInterceptedChannel());
  +        auto stream = stub->GetValues(&context_);
  +        bool raced_cancel = false;
  +        {
  +          std::lock_guard<std::mutex> lock(mu_);
  +          stub_ = std::move(stub);
  +          stream_ = std::move(stream);
  +          raced_cancel = cancelled_;
  +          if (!stream_ && !finished_) {
  +            stream_failed_ = true;
  +            finished_ = true;
  +            status_ = cancelled_
  +                          ? grpc::Status::CANCELLED
  +                          : grpc::Status(grpc::StatusCode::INTERNAL,
  +                                         "failed to open backing stream");
  +          }
  +        }
  +        if (raced_cancel) {
  +          context_.TryCancel();
  +          FinalizeBackingStream(/*need_writes_done=*/false);
  +        }
  +      }
       }
       if (methods->QueryInterceptionHookPoint(
               grpc::experimental::InterceptionHookPoints::PRE_SEND_MESSAGE)) {
  @@ -70,45 +146,155 @@
           requested_key = req_msg.key();
         }
   
  -      // Check if the key is present in the map
  -      auto search = cached_map_.find(requested_key);
  -      if (search != cached_map_.end()) {
  +      bool fail_send = false;
  +      bool cache_hit = false;
  +      {
  +        std::lock_guard<std::mutex> lock(mu_);
  +        if (stream_failed_ || finished_ || cancelled_) {
  +          last_read_failed_ = true;
  +          fail_send = true;
  +        } else {
  +          // Check if the key is present in the map
  +          auto search = cached_map_.find(requested_key);
  +          if (search != cached_map_.end()) {
  +            response_ = search->second;
  +            last_read_failed_ = false;
  +            cache_hit = true;
  +          }
  +        }
  +      }
  +
  +      if (fail_send) {
  +        methods->FailHijackedSendMessage();
  +      } else if (cache_hit) {
           std::cout << requested_key << " found in map" << std::endl;
  -        response_ = search->second;
         } else {
           std::cout << requested_key << " not found in cache" << std::endl;
  -        // Key was not found in the cache, so make a request
  -        keyvaluestore::Request req;
  -        req.set_key(requested_key);
  -        stream_->Write(req);
  -        keyvaluestore::Response resp;
  -        stream_->Read(&resp);
  -        response_ = resp.value();
  -        // Insert the pair in the cache for future requests
  -        cached_map_.insert({requested_key, response_});
  +        std::lock_guard<std::mutex> stream_lock(stream_mu_);
  +        bool abort_miss = false;
  +        {
  +          std::lock_guard<std::mutex> lock(mu_);
  +          if (stream_failed_ || finished_ || cancelled_ || !stream_) {
  +            last_read_failed_ = true;
  +            abort_miss = true;
  +          }
  +        }
  +        if (abort_miss) {
  +          methods->FailHijackedSendMessage();
  +        } else {
  +          // Key was not found in the cache, so make a request
  +          keyvaluestore::Request req;
  +          req.set_key(requested_key);
  +          keyvaluestore::Response resp;
  +          bool w_ok = stream_->Write(req);
  +          bool r_ok = w_ok && stream_->Read(&resp);
  +          if (!w_ok || !r_ok) {
  +            {
  +              std::lock_guard<std::mutex> lock(mu_);
  +              last_read_failed_ = true;
  +              stream_failed_ = true;
  +            }
  +            FinalizeBackingStreamLocked(/*need_writes_done=*/false);
  +          } else {
  +            std::lock_guard<std::mutex> lock(mu_);
  +            response_ = resp.value();
  +            last_read_failed_ = false;
  +            // Insert the pair in the cache for future requests
  +            cached_map_.insert({requested_key, response_});
  +          }
  +        }
         }
       }
       if (methods->QueryInterceptionHookPoint(
               grpc::experimental::InterceptionHookPoints::PRE_SEND_CLOSE)) {
  -      stream_->WritesDone();
  +      {
  +        std::lock_guard<std::mutex> lock(mu_);
  +        saw_pre_send_close_ = true;
  +      }
  +      std::lock_guard<std::mutex> stream_lock(stream_mu_);
  +      bool do_writes_done = false;
  +      {
  +        std::lock_guard<std::mutex> lock(mu_);
  +        do_writes_done =
  +            !finished_ && !writes_done_ && !cancelled_ && (stream_ != nullptr);
  +      }
  +      if (do_writes_done) {
  +        stream_->WritesDone();
  +        std::lock_guard<std::mutex> lock(mu_);
  +        writes_done_ = true;
  +      }
  +      bool need_finalize = false;
  +      {
  +        std::lock_guard<std::mutex> lock(mu_);
  +        need_finalize =
  +            !finished_ && (pending_recv_status_methods_ != nullptr);
  +      }
  +      if (need_finalize) {
  +        FinalizeBackingStreamLocked(/*need_writes_done=*/false);
  +      }
       }
       if (methods->QueryInterceptionHookPoint(
               grpc::experimental::InterceptionHookPoints::PRE_RECV_MESSAGE)) {
  -      keyvaluestore::Response* resp =
  -          static_cast<keyvaluestore::Response*>(methods->GetRecvMessage());
  -      resp->set_value(response_);
  +      bool fail_recv = false;
  +      std::string val;
  +      {
  +        std::lock_guard<std::mutex> lock(mu_);
  +        fail_recv = last_read_failed_ || stream_failed_ || cancelled_;
  +        if (!fail_recv) {
  +          val = response_;
  +        }
  +      }
  +      if (fail_recv) {
  +        methods->FailHijackedRecvMessage();
  +      } else {
  +        keyvaluestore::Response* resp =
  +            static_cast<keyvaluestore::Response*>(methods->GetRecvMessage());
  +        resp->set_value(val);
  +      }
       }
       if (methods->QueryInterceptionHookPoint(
               grpc::experimental::InterceptionHookPoints::PRE_RECV_STATUS)) {
  -      auto* status = methods->GetRecvStatus();
  -      *status = grpc::Status::OK;
  +      bool should_defer = false;
  +      bool already_finished = false;
  +      bool need_writes_done = false;
  +      {
  +        std::lock_guard<std::mutex> lock(mu_);
  +        should_defer = is_callback_reactor_ && !finished_ &&
  +                       !saw_pre_send_close_ && !cancelled_;
  +        if (should_defer) {
  +          pending_recv_status_methods_ = methods;
  +          defer_proceed = true;
  +        } else {
  +          already_finished = finished_;
  +          need_writes_done = !cancelled_;
  +        }
  +      }
  +      if (!should_defer) {
  +        if (!already_finished) {
  +          FinalizeBackingStream(need_writes_done);
  +        }
  +        PopulateRecvStatus(methods);
  +      }
       }
       // One of Hijack or Proceed always needs to be called to make progress.
       if (hijack) {
         // Hijack is called only once when PRE_SEND_INITIAL_METADATA is present in
         // the hook points
  +      {
  +        std::lock_guard<std::mutex> lock(mu_);
  +        awaiting_hijack_reentry_ = true;
  +      }
         methods->Hijack();
  -    } else {
  +      {
  +        std::lock_guard<std::mutex> lock(mu_);
  +        awaiting_hijack_reentry_ = false;
  +      }
  +      return;
  +    }
  +    if (!defer_proceed) {
  +      // Flush any deferred PRE_RECV_STATUS before calling Proceed() so `this`
  +      // remains alive while the current batch holds a call ref.
  +      FlushDeferredRecvStatus();
         // Proceed is an indicator that the interceptor is done intercepting the
         // batch.
         methods->Proceed();
  @@ -116,20 +302,95 @@
     }
   
    private:
  +  void FinalizeBackingStream(bool need_writes_done) {
  +    std::lock_guard<std::mutex> stream_lock(stream_mu_);
  +    FinalizeBackingStreamLocked(need_writes_done);
  +  }
  +
  +  void FinalizeBackingStreamLocked(bool need_writes_done) {
  +    bool do_writes_done = false;
  +    {
  +      std::lock_guard<std::mutex> lock(mu_);
  +      if (finished_) {
  +        return;
  +      }
  +      if (!stream_) {
  +        stream_failed_ = true;
  +        finished_ = true;
  +        status_ = cancelled_
  +                      ? grpc::Status::CANCELLED
  +                      : grpc::Status(grpc::StatusCode::INTERNAL,
  +                                     "missing backing stream");
  +        return;
  +      }
  +      do_writes_done = need_writes_done && !writes_done_ && !cancelled_;
  +    }
  +    if (do_writes_done) {
  +      stream_->WritesDone();
  +      std::lock_guard<std::mutex> lock(mu_);
  +      writes_done_ = true;
  +    }
  +    grpc::Status s = stream_->Finish();
  +    {
  +      std::lock_guard<std::mutex> lock(mu_);
  +      if (!finished_) {
  +        status_ = s;
  +        finished_ = true;
  +      }
  +    }
  +  }
  +
  +  void PopulateRecvStatus(
  +      ::grpc::experimental::InterceptorBatchMethods* methods) {
  +    auto* status = methods->GetRecvStatus();
  +    if (status != nullptr) {
  +      std::lock_guard<std::mutex> lock(mu_);
  +      *status = status_;
  +    }
  +  }
  +
  +  void FlushDeferredRecvStatus() {
  +    ::grpc::experimental::InterceptorBatchMethods* deferred = nullptr;
  +    {
  +      std::lock_guard<std::mutex> lock(mu_);
  +      if (finished_ && pending_recv_status_methods_ != nullptr) {
  +        deferred = pending_recv_status_methods_;
  +        pending_recv_status_methods_ = nullptr;
  +      }
  +    }
  +    if (deferred != nullptr) {
  +      PopulateRecvStatus(deferred);
  +      deferred->Proceed();
  +    }
  +  }
  +
     grpc::ClientContext context_;
     std::unique_ptr<keyvaluestore::KeyValueStore::Stub> stub_;
     std::unique_ptr<
         grpc::ClientReaderWriter<keyvaluestore::Request, keyvaluestore::Response>>
         stream_;
  +  std::mutex stream_mu_;
  +  std::mutex mu_;
     std::map<std::string, std::string> cached_map_;
     std::string response_;
  +  grpc::Status status_ = grpc::Status::OK;
  +  bool writes_done_ = false;
  +  bool finished_ = false;
  +  bool stream_failed_ = false;
  +  bool last_read_failed_ = false;
  +  bool saw_pre_send_close_ = false;
  +  bool cancelled_ = false;
  +  bool is_callback_reactor_ = false;
  +  bool awaiting_hijack_reentry_ = false;
  +  ::grpc::experimental::InterceptorBatchMethods* pending_recv_status_methods_ =
  +      nullptr;
   };
   
   class CachingInterceptorFactory
       : public grpc::experimental::ClientInterceptorFactoryInterface {
    public:
     grpc::experimental::Interceptor* CreateClientInterceptor(
  -      grpc::experimental::ClientRpcInfo* info) override {
  -    return new CachingInterceptor(info);
  +      grpc::experimental::ClientRpcInfo* /*info*/) override {
  +    return new CachingInterceptor(nullptr);
     }
   };
  --- a/examples/cpp/interceptors/server.cc
  +++ b/examples/cpp/interceptors/server.cc
  @@ -96,7 +96,7 @@
   
         void OnReadDone(bool ok) override {
           if (!ok) {
  -          return Finish(grpc::Status::CANCELLED);
  +          return Finish(grpc::Status::OK);
           }
           response_.set_value(get_value_from_map(request_.key().c_str()));
           StartWrite(&response_);
  ```

---

### Disclosure 6: BuildGrid BuildBox (`BuildGrid/buildbox`) — [`INC-01` Standalone]
* **Target Repository:** [gitlab.com/BuildGrid/buildbox/buildbox](https://gitlab.com/BuildGrid/buildbox/buildbox) (`https://gitlab.com/BuildGrid/buildbox/buildbox/-/issues`)
* **Audited Commit SHA:** `092667095cbb544a3b9314b20f9f9776598e1ee0` (tag `1.4.28`)
* **Verified Upstream `master` SHA:** `b8eba1e0817abe9b14e6977123a6bfd70a19bd60` (`2026-12-12`; unchanged since commit `34e04a2e`, 2019-07-22)
* **Title:** `[casd] Missing return statement in CasInstance::processWriteRequest() on invalid write_offset`
* **Report Body:**
  > In `casd/buildboxcasd_casinstance.cpp` (`196–200`), `CasInstance::processWriteRequest()` checks `if (request_message->write_offset() != bytes_written)` and constructs a temporary `grpc::Status(grpc::StatusCode::OUT_OF_RANGE, "`write_offset` is not valid");` without `return`. Because `grpc::Status` does not enforce unconditional `[[nodiscard]]`, `g++ -Wall -Wextra` emits `0` compiler warnings, and execution silently falls through to append `request_message->data()` to `output_file` (`203–206`).
  >
  > **Impact:**
  > - Sending a write with an invalid `write_offset` (e.g., `999`) whose total bytes still match the expected digest succeeds and returns `Status::OK` (`0`) instead of `OUT_OF_RANGE` (`11`).
  > - Re-sending a duplicate chunk at `write_offset = 0` corrupts the staged write buffer (e.g., `"hellohello"`) and fails later with `INVALID_ARGUMENT` (`3`) (`Data size does not match digest size.`) instead of `OUT_OF_RANGE` (`11`).
* **Minimal Reproduction:**
  - Local `libgrpc++ 1.72.0` loopback harness (`Suite 3A`–`3C`):
    ```powershell
    powershell -NoProfile -ExecutionPolicy Bypass -File .\reproductions\buildbox-cas\build_and_run.ps1
    ```
    (`Suite 3A` returns `0 ()` for `write_offset=999`; `Suite 3B` produces `"hellohello"` and returns `3`; `Suite 3C` with `return` returns `11`.)
* **Proposed Patch (`git apply --check` exit `0` vs `0926670` and `master` `b8eba1e0`):**
  ```diff
  --- a/casd/buildboxcasd_casinstance.cpp
  +++ b/casd/buildboxcasd_casinstance.cpp
  @@ -195,8 +195,8 @@ grpc::Status CasInstance::processWriteRequest(
   
           if (request_message->write_offset() != bytes_written) {
               // (Only serial writes are allowed)
  -            grpc::Status(grpc::StatusCode::OUT_OF_RANGE,
  -                         "`write_offset` is not valid");
  +            return grpc::Status(grpc::StatusCode::OUT_OF_RANGE,
  +                                "`write_offset` is not valid");
           }
   
           // All arguments are valid, appending to the buffer:
  ```
