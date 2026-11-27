# Quantitative Evaluation & Benchmark Metrics (`evaluation/collect_metrics.py`)

- **Environment:** Windows-11-10.0.22631-SP0 | Python `3.12.11` | `clang version 19.1.5`
- **Timing Protocol:** Post-warmup median and inclusive IQR (Compiler: 3+15; DS1: 1+5; DS2: 1+5).
- $O_{\text{build}} = (T_{\text{pipeline}} - T_{\text{plain}}) / T_{\text{plain}}$ (paired end-to-end overhead over plain `clang++ -fsyntax-only`); $R_2 = T_{\text{check}} / (T_{\text{decode}} + T_{\text{check}})$ (cached AST JSON).

## 1. Controlled Case Study vs. Unmodified OSS Ground-Truth Controls & Category D Triage

### 1a. Controlled Dataset 1 (`datasets/01_initial_case_study/`)

| Dataset | Cases ($N$) | TP / FP / TN / FN | Prec | Rec | Spec | $F_1$ | Plain Med [IQR] (ms) | Pipeline Med [IQR] (ms) | Check Med [IQR] (ms) | $O_{\text{build}}$ Med [IQR] (%) |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| Dataset 1: Initial Case Study | 10 | 6 / 0 / 4 / 0 | 1.000 | 1.000 | 1.000 | 1.000 | 4069.8 [1257.1] | 4255.2 [1679.3] | 5.54 [0.91] | 4.36% [0.74%] |

### 1b. Unmodified OSS Baseline (`datasets/02_unmodified_oss/`, Provenance-Separated)

| Cohort (Adjudication) | Cases ($N$) | Outcome Split | Specificity | Decode Med [IQR] (ms) | Check Med [IQR] (ms) | $R_2$ Med [IQR] (%) | Max Loop Configs |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| Confirmed Conforming Controls | 7 | TN=2 / FP=5 | 0.286 | 6.2 [14.7] | 2.44 [1.09] | 27.2% [10.6%] | 20 |
| Category D Repro Candidates [Unconfirmed] | 9 | Flagged=9 / Missed=0 | -- (unconfirmed) | 6.2 [24.3] | 2.36 [1.50] | 24.6% [14.9%] | 8 |

> **Dataset 2 Provenance Note:** Evaluated on cached upstream Clang AST JSONs (42 diagnostics total without repo-specific heuristics). Dataset 1 max loop configs = 2, Dataset 2 Controls = 20, Dataset 2 Candidates = 8. Category D candidates remain unconfirmed upstream and excluded from confirmed Recall.

## 2. Session Compiler Overhead (`.proto` `MethodOptions` $\rightarrow$ Dual `grpc.session.v1` FSMs)

| Protocol Schema | RPCs | Opt Lines | Compile Med [IQR] (ms) | Client $\|Q\| / \|\delta\|$ | Dual Server $\|Q\| / \|\delta\|$ |
| :--- | :---: | :---: | :---: | :---: | :---: |
| `handshake.proto` | 1 | 1 | 0.40 [0.01] | 6 / 6 | 6 / 6 |
| `config_stream.proto` | 1 | 1 | 0.44 [0.01] | 5 / 5 | 5 / 5 |
| `wenet.proto` | 1 | 1 | 0.60 [0.01] | 5 / 6 | 4 / 5 |
| `real_repos.proto` | 6 | 7 | 1.11 [0.02] | 28 / 31 | - / - |

## 3. Dataset 1 Breakdown (`datasets/01_initial_case_study/`, 10 Handlers)

| Case | SLOC | Annots | Plain Med [IQR] (ms) | Pipeline Med [IQR] (ms) | Check Med (ms) | $O_{\text{build}}$ (%) | Verdict | Diags |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| Ex1 Client Good | 63 | 0 | 6036.9 [1077.3] | 6148.1 [458.4] | 10.80 | 5.57% [25.47%] | PASS (OK) | 0 |
| Ex1 Client Bad Swap | 27 | 0 | 6325.7 [495.9] | 6291.5 [620.0] | 6.17 | 1.81% [5.91%] | FAIL (OK) | 4 |
| Ex1 Client Bad Leak | 36 | 0 | 5599.5 [152.8] | 6589.7 [1845.5] | 5.69 | 22.99% [33.79%] | FAIL (OK) | 3 |
| Ex1 Server Dual Good | 32 | 0 | 4353.1 [858.0] | 5081.1 [952.1] | 4.98 | 4.58% [7.87%] | PASS (OK) | 0 |
| Ex1 Server Bad Order | 17 | 0 | 4075.9 [78.3] | 4271.3 [166.0] | 4.70 | 4.30% [2.43%] | FAIL (OK) | 4 |
| Ex1 Server Missing Summ. | 24 | 0 | 4005.6 [5.1] | 4184.0 [93.0] | 4.84 | 3.86% [2.19%] | FAIL (OK) | 1 |
| Ex2 Client Good (oneof) | 56 | 0 | 4026.4 [77.9] | 4199.8 [36.0] | 6.01 | 4.92% [1.76%] | PASS (OK) | 0 |
| Ex2 Client Bad oneof | 28 | 0 | 4044.1 [128.5] | 4209.1 [382.8] | 5.27 | 4.07% [1.53%] | FAIL (OK) | 5 |
| Ex2 Client Bad PostClose | 34 | 0 | 4063.8 [651.6] | 4239.1 [1034.4] | 5.39 | 4.42% [4.30%] | FAIL (OK) | 1 |
| Ex2 Server Dual Good | 35 | 0 | 4024.0 [44.0] | 4193.8 [30.8] | 5.79 | 4.17% [0.52%] | PASS (OK) | 0 |

## 4. Dataset 2 Breakdown (`datasets/02_unmodified_oss/`, 16 Targets)

| ID | Case | Adjudication | Spec | LOC | AST MB | Decode Med (ms) | Check Med (ms) | $R_2$ (%) | Verdict | Diags |
| :--- | :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `OSS-01` | grpc/grpc Intercept (CD-01) | Cat-D Unconf. | `custom` | 78 | 1.91 | 4.66 | 2.82 | 37.7% | FLAG-REPRO | 2 |
| `OSS-02` | arrow GrpcResultStream (CTL-01) | Conforming | `custom` | 29 | 2.80 | 7.62 | 2.92 | 27.7% | TN (PASS) | 0 |
| `OSS-03` | arrow ListFlights (CD-02/03) | Cat-D Unconf. | `custom` | 23 | 1.51 | 4.60 | 2.36 | 34.6% | FLAG-REPRO | 2 |
| `OSS-04` | arrow Authenticate (CD-05/06) | Cat-D Unconf. | `custom` | 25 | 1.02 | 2.87 | 1.43 | 34.1% | FLAG-REPRO | 7 |
| `OSS-05` | buildbox StageTree (CD-07) | Cat-D Unconf. | `custom` | 66 | 2.72 | 8.54 | 2.20 | 20.5% | FLAG-REPRO | 7 |
| `OSS-06` | wenet GrpcClient (CTL-04) | Conforming | `custom` | 26 | 1.07 | 3.25 | 0.87 | 21.1% | FP (FLAG) | 2 |
| `OSS-07` | wenet Server (CD-12) | Cat-D Unconf. | `custom` | 21 | 2.02 | 6.20 | 2.01 | 24.6% | FLAG-REPRO | 3 |
| `OSS-08` | triton Good (CTL-03) | Conforming | `custom` | 161 | 20.93 | 66.09 | 27.74 | 30.1% | FP (FLAG) | 1 |
| `OSS-09` | triton Post-Stop (CD-11) | Cat-D Unconf. | `custom` | 161 | 20.93 | 64.17 | 15.67 | 19.7% | FLAG-REPRO | 4 |
| `OSS-10` | gcloud InsertObjectMedia | Conforming | `custom` | 81 | 2.24 | 6.24 | 2.35 | 27.2% | FP (FLAG) | 3 |
| `OSS-11` | gcloud UploadChunk | Conforming | `custom` | 69 | 1.93 | 5.78 | 2.44 | 29.3% | FP (FLAG) | 3 |
| `OSS-12` | arrow ListActions (CD-04/FP-01) | Cat-D Unconf. | `default-L1` | 19 | 0.57 | 3.04 | 1.84 | 38.0% | FLAG-REPRO | 2 |
| `OSS-13` | arrow DoFinish (CTL-01) | Conforming | `default-L1` | 36 | 1.25 | 5.87 | 1.02 | 14.8% | FP (FLAG) | 2 |
| `OSS-14` | buildbox upload(str) (CTL-02) | Conforming | `default-L1` | 67 | 9.25 | 33.37 | 2.64 | 7.3% | TN (PASS) | 0 |
| `OSS-15` | buildbox uploadFdRegion (CD-08) | Cat-D Unconf. | `default-L1` | 79 | 9.25 | 34.76 | 3.52 | 9.2% | FLAG-REPRO | 2 |
| `OSS-16` | buildbox download (CD-09) | Cat-D Unconf. | `default-L1` | 74 | 7.46 | 28.91 | 5.17 | 14.6% | FLAG-REPRO | 2 |
