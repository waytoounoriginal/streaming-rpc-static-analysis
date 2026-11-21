# Runtime Verification Findings: Apache Arrow Flight C++ (`apache/arrow`) — `CD-02`..`CD-06`

**Provenance & Naming Convention:** Protocol bugs here belong to **Category D (`[CANDIDATE / UNCONFIRMED UPSTREAM]`)** — *"Reproduced locally"* means verified in `libgrpc++ 1.72.0` loopback runs, **not** accepted upstream. Canonical IDs map to [`docs/04_Candidate_Bugs_and_Disclosure_Drafts.md`](../../docs/04_Candidate_Bugs_and_Disclosure_Drafts.md) and [`reproductions/README.md`](../README.md) (`CD-*` = Category D bug, `CTL-*` = control, `FP-*` = false positive/retracted claim; legacy `1A..1E` and `T0..T5` are repo-local tags only).  
**Upstream Commit Audited:** `fb767a7cae8a52bd52166628b73353d3d85ca88f`  
**Runtime Stack:** Windows 11, MSYS2 UCRT64, `g++.exe (Rev8, Built by MSYS2 project) 15.2.0`, `libprotoc 31.1`, real **`libgrpc++ 1.72.0`** (`-DPROTOBUF_USE_DLLS`)  
**Loopback Telemetry Evidence:** [`TEST_OUTPUT.txt`](./TEST_OUTPUT.txt) (normal execution + `GRPC_TRACE=api,call_error GRPC_VERBOSITY=INFO`)

---

## 1. Executive Summary & Per-Bug Verdicts

Using a real `libgrpc++ 1.72.0` loopback `arrow.flight.protocol.FlightService::Service` compiled from verbatim [`proto/Flight.proto`](./proto/Flight.proto) and instrumented with a `grpc::experimental::ClientInterceptorFactoryInterface` mirroring `GrpcClientInterceptorAdapter` (`grpc_client.cc:112-162`), we empirically settled every candidate claim for Apache Arrow Flight C++:

| Canonical ID *(Legacy Tag)* | Method & Real Upstream Location | Original Claim in Prior Thesis Docs | Local Verdict *(Upstream: Unconfirmed)* | Real `libgrpc++ 1.72.0` Evidence (`TEST_OUTPUT.txt`) |
| :--- | :--- | :--- | :--- | :--- |
| **`CTL-01`** *(Baseline)* | `GrpcResultStream` (`DoAction`, `grpc_client.cc:496-559`) | Conforming RAII wrapper calling `TryCancel()` + `Finish()` on teardown | **VERIFIED CONFORMING (`TN`)** | `T0a`: `POST_RECV_STATUS=1`, `CallCompleted=1` (`OK`).<br/>`T0b` (early exit): `PRE_SEND_CANCEL=2`, `POST_RECV_STATUS=1`, `CallCompleted=1` (`CANCELLED`). |
| **`CD-02`** *(`Bug 1A`)* | `ListFlights` (`grpc_client.cc:907`) | `RETURN_NOT_OK(internal::FromProto(...))` skips `Finish()` on malformed `pb::FlightInfo` | **REPRODUCED (Cat. D)** | `T1b`, `T1b_stream` (`FlightDescriptor::UNKNOWN`) and `T1c` (invalid `Location` URI `"://not-a-valid-uri"`): `PRE_SEND_CANCEL=0`, **`POST_RECV_STATUS=0`**, **`CallCompleted=0`**. Server status `DATA_LOSS` & trailers lost. |
| **`CD-03`** *(`Bug 1B`)* | `ListFlights` (`grpc_client.cc:910-911`) | `rpc.context.TryCancel(); RETURN_NOT_OK(options.stop_token.Poll());` skips `Finish()` | **REPRODUCED (Cat. D)** | `T2a` (pre-cancelled) & `T2b` (mid-stream): `PRE_SEND_CANCEL=1`, `server_saw_cancelled=1`, yet **`POST_RECV_STATUS=0`**, **`CallCompleted=0`**. |
| **`FP-01`** *(`Bug 1C`)* | `ListActions` (`grpc_client.cc:935`, *NOT* `1067-1091`) | `RETURN_NOT_OK(internal::FromProto(pb_type, &type))` skips `Finish()` on invalid `pb::ActionType` | **FALSE POSITIVE** *(dead error path)* | `serialization_internal.cc:124-128` (`FromProto(pb::ActionType, ActionType*)`) performs zero validation and unconditionally returns `Status::OK()`. `T3a` ran to `Finish()` with `POST_RECV_STATUS=1`, `CallCompleted=1`. *(Syntactically present in AST, dynamically unreachable; invalid UTF-8 in proto3 fails earlier inside gRPC/Protobuf deserialization during `Read()` before `FromProto()` is called.)* |
| **`CD-04`** *(`Bug 1D`)* | `ListActions` (`grpc_client.cc:938-939`, *NOT* `1067-1091`) | `rpc.context.TryCancel(); RETURN_NOT_OK(options.stop_token.Poll());` skips `Finish()` | **REPRODUCED (Cat. D)** | `T3b` (mid-stream cancel): `Status=Cancelled`, `PRE_SEND_CANCEL=1`, **`POST_RECV_STATUS=0`**, **`CallCompleted=0`**. |
| **`FP-02`** *(`Bug 1E orig`)* | `AuthenticateInternal` *(cited at wrong lines `592-624`; real lines `1067-1091`)* | Normal path calls `WritesDone()` then returns `Status::OK()` without `Finish()`, masking `UNAUTHENTICATED` as `OK` | **RETRACTED / FALSE POSITIVE** *(fabricated code & wrong lines)* | Upstream lines `588-626` are `GrpcGarbageBin`. Real `AuthenticateInternal` (`1067-1091`) **DOES call `FromGrpcStatus(stream->Finish(), &rpc.context)` at line 1089**. `T4a_basic_unauth` returned `Unauthenticated: Invalid credentials` (`POST_RECV_STATUS=1`, `CallCompleted=1`), NOT `OK`. |
| **`CD-05`** *(`Bug 1E-R1`)* | `AuthenticateInternal` (`grpc_client.cc:1074`) | `RETURN_NOT_OK(auth_handler_->Authenticate(...))` skips `TryCancel()`/`Finish()` when `Authenticate()` fails after clean `Read()`/`Write()` | **REPRODUCED (Cat. D)** | `T4b_handler_reject`: handler reads server challenge (`Read()` succeeds so `GrpcClientAuthReader` does not call `Finish()`), returns `Status::Invalid`. Observed: `PRE_SEND_CLOSE=0`, `PRE_SEND_CANCEL=0`, **`POST_RECV_STATUS=0`**, **`CallCompleted=0`**. *(Defensive hardening note: the `!finished_writes` branch at `1077-1081` also syntactically omits `Finish()`, though never triggered in HTTP/2 runs.)* |
| **`CD-06`** *(`Bug 1E-R2`)* | `AuthenticateInternal` (`grpc_client.cc:1077-1081`) | `if (!finished_writes) return MakeFlightError(FlightStatusCode::Internal, ...)` omits `Finish()` | **RETRACTED AS STANDALONE BUG** *(defensive hardening note under `CD-05`)* | `T4c_immediate_nodelay` (`UNIMPLEMENTED`), `T4c_delayed_writesdone` (40ms delay after immediate server `UNAUTHENTICATED`), and **`T5c_delayed_wd`** all had `stream->WritesDone() == true` (`PRE_SEND_CLOSE=1, PRE_SEND_CANCEL=0`) in `libgrpc++ 1.72.0` over HTTP/2, proceeding directly to `1089` `Finish()`. Thus **`CD-06` was never dynamically exercised** (neither buggy nor fixed branch) and is retracted as a standalone bug claim. |
| **Fixes (`T5*`)** | `ListFlights_Fixed`, `ListActions_Fixed`, `AuthenticateInternal_Fixed` | Explicit `TryCancel()` + `Finish()` on every early exit (and `Finish()` when `!finished_writes`) | **FIX VERIFIED LOCALLY** *(except unreached `!finished_writes`)* | `T5a_bad_desc`, `T5a_stop`, `T5b_stop`, and `T5c_auth_reject` dynamically verified early-exit fixes (**`POST_RECV_STATUS=1`**, **`CallCompleted=1`**, zero hangs). `T5c_delayed_wd` also had `WritesDone() == true` (`PRE_SEND_CLOSE=1, PRE_SEND_CANCEL=0`), so `!finished_writes` was not dynamically exercised. |

---

## 2. Empirical `libgrpc++ 1.72.0` Mechanics: What Actually Happens When `Finish()` Is Skipped

Combining the interceptor counters in Section 1 and the `GRPC_TRACE=api,call_error` logs in Section 3 of [`TEST_OUTPUT.txt`](./TEST_OUTPUT.txt) settles how real `libgrpc++ 1.72.0` behaves on every teardown variant:

1. **`~ClientContext()` / `grpc_call_unref` DOES cancel C-core HTTP/2 calls (`T1b`, `T1b_stream`, `T1c`, `T4b_handler_reject`):**
   - Destroying `ClientReader` + `ClientContext` without `TryCancel()` or `Finish()` triggers `filter_stack_call.cc: CancelWithError CLI CANCELLED:CANCELLED` inside gRPC C core (`RST_STREAM` error code 8 on the wire; `T1b_stream` observed `server_saw_cancelled=1`).
   - Thus, unlike raw C sockets left open indefinitely, **transport buffers and HTTP/2 streams are reclaimed once `ClientRpc` goes out of scope**. We must **not** claim an infinite OS file-descriptor or socket hang when `ClientRpc` drops locally.
2. **Skipping `stream->Finish()` STILL breaks the `libgrpc++` C++ lifecycle contract and suppresses `POST_RECV_STATUS` (`CallCompleted`):**
   - Look at Section 3 of `TEST_OUTPUT.txt`: `ops[0]: RECV_STATUS_ON_CLIENT` is **only** submitted when `Finish()` runs (`T0a`, `T0b`, `T1a`, `T3a`, `T4a_*`, `T4c_*`, `T5*`).
   - Whenever `Finish()` is skipped — **even when `rpc.context.TryCancel()` WAS called (`T2a`, `T2b`, `T3b`: `PRE_SEND_CANCEL=1`)** — `RECV_STATUS_ON_CLIENT` is never started, so:
     - `InterceptionHookPoints::POST_RECV_STATUS` **never fires** (`POST_RECV_STATUS=0`).
     - Arrow's `GrpcClientInterceptorAdapter::Intercept` (`grpc_client.cc:135-143`) **never invokes `ReceivedHeaders(*methods->GetRecvTrailingMetadata())` or `middleware->CallCompleted(status)`** (`CallCompleted=0`).
     - Any registered `ClientMiddleware` tracking RPC latency, active span counts, OpenTelemetry spans, or auth-header rotation permanently leaks/drops completion for that call.
     - Without `Finish()`, trailing metadata and any actual server status (e.g., `DATA_LOSS` in `T1b_stream`, `UNAUTHENTICATED` in `T4b_handler_reject`) are discarded client-side.
   - Note also a subtle distinction shown in `T1b_stream` vs. `T2b`: skipping `TryCancel()` before early destruction (`T1b_stream`, `T4b_handler_reject`) also bypasses `ClientContext::TryCancel()`'s `PRE_SEND_CANCEL` hook (`PRE_SEND_CANCEL=0` despite C-core sending `RST_STREAM`).
3. **`stream->WritesDone()` on immediate server half-close (`T4c_immediate_nodelay`, `T4c_delayed_writesdone`, `T5c_delayed_wd`):**
   - Even when the server returned `grpc::StatusCode::UNIMPLEMENTED` or `UNAUTHENTICATED` immediately (and in `T4c_delayed_writesdone` / `T5c_delayed_wd`, the client waited `40ms` before calling `WritesDone()`), `libgrpc++ 1.72.0` returned `WritesDone() == true` (`PRE_SEND_CLOSE=1, PRE_SEND_CANCEL=0`), drained empty `Read()`, and called line `1089` `stream->Finish()` (`POST_RECV_STATUS=1`, server error preserved). Because `T5c_delayed_wd` also had `WritesDone() == true`, neither the buggy `1078-1081` branch nor the fixed `!finished_writes` branch was dynamically exercised; `CD-06` is retracted as a standalone bug claim and retained solely as a 1-line defensive hardening note under `CD-05`.
4. **Proto3 UTF-8 `string` wire guard before `FromProto(ActionType)` (`T3a` finding during development):**
   - While constructing `T3a`, sending raw invalid UTF-8 bytes (`0xff`) in `ActionType.type` failed inside Protobuf C++ `wire_format_lite.cc:578` during gRPC's `stream->Read(&pb_type)` deserialization, causing `Read()` to return `false` and exit the loop directly to line 940 `stream->Finish()` — never reaching `internal::FromProto()` at line 935. Meanwhile, for any valid UTF-8 `ActionType` (including empty strings or unrecognized control bytes), `FromProto(const pb::ActionType&, ActionType*)` (`serialization_internal.cc:124-128`) unconditionally returns `Status::OK()`. Hence line 935 (`RETURN_NOT_OK(internal::FromProto(pb_type, &type))`) is unreachable dead error handling unless `FromProto(ActionType)` adds validation in a future version of Arrow.
5. **RAII Scope Clarification (`GrpcResultStream` vs. `FinishableDataStream`):**
   - Only `GrpcResultStream` (`grpc_client.cc:496-559`, specifically destructor `504-514`) performs RAII teardown (`TryCancel()` + `Finish()` upon destruction) and serves as conforming control **`CTL-01`**.
   - By contrast, `FinishableDataStream` (`grpc_client.cc:262-314`, `transport.h:100-157`) inherits `~TransportDataStream() = default;` and performs `DoFinish()` explicitly via `ClientDataStream::Finish(Status)` rather than destructor RAII.

---

## 3. Canonical Classification & Verified Upstream Locations (`apache/arrow` @ `fb767a7`)

1. **Confirmed Category D Protocol Candidates (`grpc_client.cc` @ `fb767a7`):**
   - **`CD-02` (`ListFlights`, `892-914` -> `L907`):** `RETURN_NOT_OK(internal::FromProto(...))` skips `Finish()` on `FlightDescriptor::UNKNOWN` (`serialization_internal.cc:282-297`) or invalid endpoint URIs (`Location::Parse`, `serialization_internal.cc:193-195, 321`). *(Note: `app_metadata` at `serialization_internal.cc:327` copies raw bytes unconditionally and does not fail.)*
   - **`CD-03` (`ListFlights`, `L910-911`):** `rpc.context.TryCancel(); RETURN_NOT_OK(options.stop_token.Poll());` skips `Finish()` (`POST_RECV_STATUS=0`, `CallCompleted=0`).
   - **`CD-04` (`ListActions`, `923-941` -> `L938-939`):** `rpc.context.TryCancel(); RETURN_NOT_OK(options.stop_token.Poll());` skips `Finish()` (`POST_RECV_STATUS=0`, `CallCompleted=0`).
   - **`CD-05` (`AuthenticateInternal`, `1067-1091` -> `L1074`):** `RETURN_NOT_OK(auth_handler_->Authenticate(...))` skips `TryCancel()` + `Finish()` after clean `Read()`/`Write()`. *(1-line defensive hardening note: `!finished_writes` at `L1077-1081` also omits `Finish()` syntactically, though unreached on HTTP/2.)*
2. **Retracted Claims & Unreachable False Positives:**
   - **`FP-01` (`ListActions`, `L935`):** `RETURN_NOT_OK(internal::FromProto(pb_type, &type))` is syntactically present in AST but dynamically unreachable (`serialization_internal.cc:124-128` unconditionally returns `Status::OK()`).
   - **`FP-02` (Retracted `592-624` claim):** Lines `588-626` are `GrpcGarbageBin`; real `AuthenticateInternal` (`1067-1091`) calls `FromGrpcStatus(stream->Finish(), &rpc.context)` at `L1089`, and `GrpcClientAuthSender::Write` (`231`) / `GrpcClientAuthReader::Read` (`253`) also call `stream_->Finish()` on read/write failure.
   - **`CD-06` (Retracted as standalone bug, `L1077-1081`):** `WritesDone()` returned `true` in `T4c_immediate_nodelay`, `T4c_delayed_writesdone`, and `T5c_delayed_wd`; never dynamically exercised and retained only as a 1-line defensive hardening note under `CD-05`.
3. **Conforming Control (`CTL-01`):**
   - `GrpcResultStream` (`496-559`) reliably runs RAII `TryCancel()` + `Finish()` in `~GrpcResultStream()` (`504-514`). `FinishableDataStream` (`262-314`) uses explicit `DoFinish()` rather than destructor RAII (`~TransportDataStream() = default;`).


---

## Methodology & Limitations

- **Verification Tier 2 — Extracted Standalone Loopback Harness (Not Full Upstream Build):** Full Apache Arrow C++ (`libarrow_flight`, Parquet/IPC dependencies, CMake toolchain) was not compiled natively on Windows MSYS2. Instead, `repro_arrow_flight.cpp` faithfully extracts the audited `ListFlights`, `ListActions`, `AuthenticateInternal`, `GrpcResultStream`, and `GrpcClientInterceptorAdapter` control-flow paths and runs them against verbatim `proto/Flight.proto` stubs (`protoc 31.1`) and real `libgrpc++ 1.72.0` over HTTP/2 loopback.
- **Simulated Triggers & Threats to Validity:**
  - Malformed `FlightInfo` payloads (`FlightDescriptor::UNKNOWN`, invalid endpoint URI), `StopToken` cancellations, `ClientAuthHandler` challenge errors (`1E-R1`), and immediate `UNIMPLEMENTED`/`UNAUTHENTICATED` rejections (`1E-R2`) are generated by the loopback harness rather than an external Arrow Flight server or real Parquet/IPC stream.
  - Whether upstream call sites trigger those error exits relies on direct inspection of `apache/arrow` (`grpc_client.cc` and `serialization_internal.cc` at `fb767a7`), which also established that `FromProto(ActionType)` unconditionally returns `Status::OK()` (`1C` dynamically unreachable).
  - All runs executed on Windows 11 MSYS2 UCRT64 (`g++ 15.2.0`, `libgrpc++ 1.72.0`); local `WritesDone()` behavior (`1E-R2`) and teardown timing may vary across gRPC versions or Linux event-loop scheduling.
