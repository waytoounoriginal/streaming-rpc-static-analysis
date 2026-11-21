# Skeptical Runtime Verification Findings — `triton-inference-server/client` (`CD-10`, `CD-11`)

**Provenance & Naming Convention:** `CD-10` and `CD-11` are **Category D (`[CANDIDATE / UNCONFIRMED UPSTREAM]`)** gRPC protocol/typestate defects mapped in [`docs/04_Candidate_Bugs_and_Disclosure_Drafts.md`](../../docs/04_Candidate_Bugs_and_Disclosure_Drafts.md) and [`reproductions/README.md`](../README.md). Legacy IDs `2A`, `2B`, `2C`, `2D` below are **Triton harness tags** (`Repo #2 + A/B/C/D`), **not** provenance Categories A–D; `INC-02` and `INC-03` are incidental C++ bugs outside session-type scope, and *"Reproduced"* means verified locally, not accepted upstream.  
**Target Upstream Repository:** `triton-inference-server/client` (commit `13095d26b544a814d2b07f923d52e3d12eb859fa`)  
**Runtime Environment:** Windows MSYS2 UCRT64 (`g++ 15.2.0`, `libprotoc 31.1`, `libgrpc++ 1.72.0`, real loopback `inference::GRPCInferenceService::ModelStreamInfer`)  
**Compilation Scope:** Direct compilation of unmodified upstream `src/c++/library/grpc_client.cc` and `src/c++/library/common.cc` (zero abstraction or mocking of client internals).

---

## 1. Executive Summary & Per-Claim Verdicts

| Canonical ID *(Legacy Tag)* | Local Verdict *(Upstream: Unconfirmed)* | Summary of Empirical Evidence |
|---|---|---|
| **`INC-02`** *(Incidental C++ UB; `Bug 2A-1`)*: Uninitialized `enable_stream_stats_` (`grpc_client.h:674`, `grpc_client.cc:1737–1745`) | **REPRODUCED (Incidental C++ UB)** | `bool enable_stream_stats_;` has no default member initializer (`grpc_client.h:674`) and is omitted from `InferenceServerGrpcClient::InferenceServerGrpcClient(...)` (`grpc_client.cc:1737–1745`). Compiling with `-Weffc++` warns explicitly at `grpc_client.cc:1737:1`. Poisoning heap allocations before `Create()` with `0x00` vs `0xAA` flips `AsyncStreamInfer()` control flow (`allocs_during_AsyncStreamInfer=5` vs `7`) as `if (enable_stream_stats_)` allocates `RequestTimers` and pushes to `ongoing_stream_request_timers_` under `0xAA`. |
| **`CD-10`** *(Cat. D lifecycle order; `Bug 2A-2`)*: Null `grpc_stream_` Dereference before `StartStream()` (`grpc_client.cc:1447`) | **REPRODUCED (`0xC0000005` / Cat. D)** | `AsyncStreamInfer()` (`grpc_client.cc:1422–1461`) performs **no** check on `grpc_stream_` or `stream_worker_.joinable()`, even though `grpc_client.h:633–634` documents that `StartStream()` must be called first. Unlike sibling methods (`StartStream`, `StopStream`, `PreRunProcessing`) that return `Error`, `AsyncStreamInfer()` unconditionally calls `grpc_stream_->Write(infer_request_)` on a default-constructed `nullptr` `std::shared_ptr`, crashing immediately with `0xC0000005` (`STATUS_ACCESS_VIOLATION`) at `grpc_client.cc:1447` inside `WriterInterface::Write`. |
| **`CD-11`** *(Cat. D analyzer-flagged; `Bug 2B`)*: Post-`StopStream()` Stream Reuse (`grpc_client.cc:1402–1461`) | **REPRODUCED — With Runtime Refinement (Cat. D)** | `StopStream()` (`grpc_client.cc:1402–1420`) calls `WritesDone()` / `TryCancel()`, joins `stream_worker_` (which calls `grpc_stream_->Finish()` at line `1734`), and **does not** call `grpc_stream_.reset()`, clear `enable_stream_stats_`, or drain `ongoing_stream_request_timers_`. **Important nuance:** On real `libgrpc++ 1.72.0`, calling `grpc_stream_->Write()` after `WritesDone()` + `Finish()` does **not** crash (`ExitCode` does not fault); `cq_.Pluck(&ops)` returns `false`, so `AsyncStreamInfer()` returns `Error("Stream has been closed.")`. **However**, because `enable_stream_stats_` remains `true`, `AsyncStreamInfer()` pushes a **phantom `RequestTimers` entry** onto `ongoing_stream_request_timers_` at line `1445` *before* `Write()` fails and **never pops it**. A subsequent `StartStream()` session inherits that stale timer, corrupting Session 2's latency statistics from ~1–2 ms to **89.5126 ms** (graceful stop) / **122.884 ms** (cancelled stop) and causing a permanent off-by-one queue shift. |
| **`CTL-03`** *(Guard control; `1_guards`)*: Double `StartStream()` / Premature or Double `StopStream()` | **NOT A BUG (Already Guarded)** | Verified as properly guarded upstream: `StartStream()` checks `if (stream_worker_.joinable())` (`grpc_client.cc:1360`), `StartStream(nullptr)` checks `if (callback == nullptr)` (`grpc_client.cc:1367`), and `StopStream()` checks `if (stream_worker_.joinable())` (`grpc_client.cc:1404`). `StartStream()` after `StopStream()` also reconstructs `grpc_context_` in-place (`grpc_client.cc:1375–1376`). |
| **`INC-03`** *(Incidental queue leak; `2d_inflight_cancel`)*: Unpopped In-Flight Timers on `StopStream(true)` | **REPRODUCED (`ExitCode: 1`)** | When a request is in-flight (`hold_response=true`) and `StopStream(/*cancel_requests=*/true)` cancels the RPC before the server responds, `AsyncStreamTransfer()` exits on `Read() == false` without popping `ongoing_stream_request_timers_`, and the synthesized `"Locally cancelled by application!"` callback never pops timers either. A subsequent `StartStream()` session inherits the orphaned timer (`s2_delta_ms = 290.14 ms` unpatched). |
| **Unified Fix (`triton_client_fix.patch`, Part B)** | **FIX VERIFIED LOCALLY (All 7 Modes Pass)** | Applying the unified 4-defect patch (`enable_stream_stats_{false}`, `grpc_stream_.reset()` + `enable_stream_stats_ = false` + `ongoing_stream_request_timers_` drain under `stream_mutex_` in `StopStream()`, and `if (!grpc_stream_ \|\| !stream_worker_.joinable())` in `AsyncStreamInfer()`) passes `git apply --check` cleanly against `13095d2` (UTF-8 without BOM) and passes **all 7 modes** (`ExitCode: 0`): `2a_zero`/`2a_aa` (`allocs=3`), `2b_after_stop` (`s2_delta_ms = 0.491 ms`), `2b_cancel_after_stop` (`s2_delta_ms = 0.3212 ms`), and `2d_inflight_cancel` (`s2_delta_ms = 0.5372 ms`). |

---

## 2. Exact Upstream Code Audit

### 2.1 `src/c++/library/grpc_client.h`
- **Line 671:** `std::shared_ptr<grpc::ClientReaderWriter<inference::ModelInferRequest, inference::ModelStreamInferResponse>> grpc_stream_;` (default-initializes to `nullptr`).
- **Line 674:** `bool enable_stream_stats_;` — **no default member initializer**.
- **Line 675:** `std::queue<std::unique_ptr<RequestTimers>> ongoing_stream_request_timers_;`
- **Line 677:** `std::atomic<bool> stream_cancel_requested_{false};` (explicitly initialized, unlike `enable_stream_stats_`).

### 2.2 `src/c++/library/grpc_client.cc`
- **Lines 1355–1399 (`StartStream`):**
  - Line `1360`: Guards active stream reuse via `if (stream_worker_.joinable())`.
  - Line `1367`: Guards null callback via `if (callback == nullptr)`.
  - Lines `1375–1376`: Reconstructs `grpc_context_` in-place so `StartStream()` can be called again after `StopStream(true)`.
  - Line `1379`: `enable_stream_stats_ = enable_stats;`
  - Line `1390`: `grpc_stream_ = stub_->ModelStreamInfer(&grpc_context_);`
  - Does **not** clear `ongoing_stream_request_timers_`.
- **Lines 1401–1420 (`StopStream`):**
  - Line `1404`: `if (stream_worker_.joinable())`
  - Lines `1405–1410`: Either `TryCancel()` or `grpc_stream_->WritesDone()`
  - Line `1412`: `stream_worker_.join();` (`AsyncStreamTransfer()` calls `grpc_stream_->Finish()` at line `1734`)
  - Missing: `grpc_stream_.reset()`, `enable_stream_stats_ = false`, and draining `ongoing_stream_request_timers_`.
- **Lines 1422–1461 (`AsyncStreamInfer`):**
  - **Zero** validation of `grpc_stream_` or `stream_worker_.joinable()`.
  - Lines `1428, 1439, 1443`: Branches on `enable_stream_stats_`.
  - Line `1445`: `ongoing_stream_request_timers_.push(std::move(timer));` **before** calling `Write()`.
  - Line `1447`: `bool ok = grpc_stream_->Write(infer_request_);`
  - Lines `1458–1460`: On `!ok`, returns `Error("Stream has been closed.")` **without** removing the timer pushed at line `1445`.

---

## 3. Verbatim Key Runtime Observations (from `TEST_OUTPUT.txt`)

### 3.1 `CD-10` & `INC-02` (`Bug 2A`: `AsyncStreamInfer` before `StartStream`, Unpatched)
- **`2a_zero` (`0x00` heap fill):**
  - `ExitCode: -1073741819 (0xC0000005)`
  - `[SEH] ExceptionCode=0xc0000005 FaultRVA=0x14008d707 allocs_during_AsyncStreamInfer=5`
  - `addr2line(FaultRVA): grpc::internal::WriterInterface<inference::ModelInferRequest>::Write(...) at .../grpcpp/support/sync_stream.h:125`
  - `addr2line(frame 0x14000f2d4): triton::client::InferenceServerGrpcClient::AsyncStreamInfer(...) at .../src/c++/library/grpc_client.cc:1447`
- **`2a_aa` (`0xAA` heap fill):**
  - `ExitCode: -1073741819 (0xC0000005)`
  - `[SEH] ExceptionCode=0xc0000005 FaultRVA=0x14008d707 allocs_during_AsyncStreamInfer=7`
  - The jump from `5` to `7` heap allocations proves `enable_stream_stats_` retained `0xAA` (`true`) and executed `new RequestTimers()` + `std::vector<uint64_t>` allocation before dereferencing null `grpc_stream_` at line `1447`.

### 3.2 `CD-11` & `INC-03` (`Bug 2B` & `2d_inflight_cancel`, Unpatched)
- **`2b_after_stop`:**
  - `[2b_after_stop] After StopStream(false): completed=1 s1_ms=2.065`
  - `[2b_after_stop] AsyncStreamInfer AFTER StopStream: ok=0 msg='Stream has been closed.' allocs_during_AsyncStreamInfer=7`
  - `[2b_after_stop] Session2 StartStream ok=1 AsyncStreamInfer ok=1 completed=2 s2_delta_ms=89.5126`
- **`2b_cancel_after_stop`:**
  - `[2b_cancel_after_stop] After StopStream(true): completed=1 s1_ms=1.4467`
  - `[2b_cancel_after_stop] AsyncStreamInfer AFTER StopStream: ok=0 msg='Stream has been closed.' allocs_during_AsyncStreamInfer=7`
  - `[2b_cancel_after_stop] Session2 StartStream ok=1 AsyncStreamInfer ok=1 completed=2 s2_delta_ms=122.884`
- **`2d_inflight_cancel`:**
  - `ExitCode: 1 (0x00000001)`
  - `[2d_inflight_cancel] Session2 completed=1 s2_delta_ms=290.14`

### 3.3 False-Positive Check on `libgrpc++ 1.72.0` Behavior & Mid-Stream `Write() == false` Design Note
- Calling `grpc::ClientReaderWriter::Write()` after `WritesDone()` + `Finish()` on `libgrpc++ 1.72.0` does **not** crash or trigger `ABSL_CHECK`—`cq_.Pluck(&ops)` returns `false` and `AsyncStreamInfer()` returns `Error("Stream has been closed.")`.
- The **concrete runtime impact** of omitting `grpc_stream_.reset()`, `enable_stream_stats_ = false`, `ongoing_stream_request_timers_` draining, and the `AsyncStreamInfer()` active-stream guard is **silent statistics queue corruption** across stream sessions (`~89–290 ms` fabricated latency + permanent off-by-one `RequestTimers` misalignment), alongside violating gRPC's `ClientReaderWriter` post-`Finish()` API contract.
- **Mid-stream `Write() == false` timer bounding:** `AsyncStreamInfer()` must push `timer` onto `ongoing_stream_request_timers_` *before* `grpc_stream_->Write()` so a fast response read by `AsyncStreamTransfer()` on `stream_worker_` cannot race ahead and miss its timer. Because `ongoing_stream_request_timers_` is a `std::queue<std::unique_ptr<RequestTimers>>` in the public `grpc_client.h` header, it only supports `pop()` from the front (popping front on a mid-stream `Write() == false` would evict an earlier in-flight request's timer, while switching `std::queue` to `std::deque` changes the header's member type/ABI). Instead, draining `ongoing_stream_request_timers_` under `stream_mutex_` inside `StopStream()` (which must precede any subsequent `StartStream()` and is called by `~InferenceServerGrpcClient()`) cleanly bounds any mid-stream `Write() == false` or cancelled in-flight timer and eliminates cross-session corruption without an invasive header container change.

### 3.4 Verification of Unified Fix (`Part B: triton_client_fix.patch`)
- **Patch Checks:** `Patch BOM check: UTF-8 without BOM (OK)`, `git apply --check: PASS` against `triton-inference-server/client` @ `13095d2`.
- **All 7 Modes Pass (`ExitCode: 0`):**
  - `0_baseline`: `ExitCode: 0`, `completed=1 total_ms=0.7735`
  - `1_guards`: `ExitCode: 0`
  - `2a_zero`: `ExitCode: 0`, `ok=0 msg='Stream is not active; call StartStream() before AsyncStreamInfer().' allocs_during_AsyncStreamInfer=3`
  - `2a_aa`: `ExitCode: 0`, `ok=0 msg='Stream is not active; call StartStream() before AsyncStreamInfer().' allocs_during_AsyncStreamInfer=3`
  - `2b_after_stop`: `ExitCode: 0`, `s1_ms=0.9212`, `s2_delta_ms=0.491`
  - `2b_cancel_after_stop`: `ExitCode: 0`, `s1_ms=0.701`, `s2_delta_ms=0.3212`
  - `2d_inflight_cancel`: `ExitCode: 0`, `Session2 completed=1 s2_delta_ms=0.5372`


---

## Methodology & Limitations

- **Verification Tier 1 — Direct Unmodified Upstream Compilation:** This reproduction compiles unmodified upstream `src/c++/library/grpc_client.cc` and `common.cc` (`13095d2`) directly against official `grpc_service.proto` and `model_config.proto` stubs (`protoc 31.1`) and real `libgrpc++ 1.72.0`. Neither `InferenceServerGrpcClient` nor its `RequestTimers` state machine was re-implemented or mocked.
- **Harness Instrumentation & Environment Scope:**
  - The server side is an in-process loopback `GRPCInferenceService::ModelStreamInfer` handler returning deterministic (or delayed for `2d_inflight_cancel`) responses rather than GPU model execution in `tritonserver`.
  - Heap poisoning (`0x00` / `0xAA` via custom `operator new`), allocation counting, and Windows SEH exception capture (`0xC0000005` + `addr2line`) are instrumentation wrappers in `triton_repro_test.cpp` designed to make UB/null dereferences deterministically observable.
  - All runs executed on Windows 11 MSYS2 UCRT64 (`g++ 15.2.0`, `libgrpc++ 1.72.0`); post-`Finish()` `Write()` return values (`"Stream has been closed."`) and measured millisecond latencies reflect this toolchain rather than upstream Linux builds.
