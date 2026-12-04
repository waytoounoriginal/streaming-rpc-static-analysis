# Quantitative Evaluation & Benchmark Metrics (`evaluation/collect_metrics.py`)

- **Environment:** Windows-11-10.0.22631-SP0 | Python `3.12.11` | `clang version 19.1.5`
- **Timing Protocol:** Post-warmup median and inclusive IQR (Compiler: 3+15; DS1: 1+5; DS2: 1+5).
- $O_{\text{build}} = (T_{\text{pipeline}} - T_{\text{plain}}) / T_{\text{plain}}$ (paired end-to-end overhead over plain `clang++ -fsyntax-only`); $R_2 = T_{\text{check}} / (T_{\text{decode}} + T_{\text{check}})$ (cached AST JSON).

## 1. Controlled Case Study vs. Unmodified OSS Ground-Truth Controls & Category D Triage

### 1a. Controlled Dataset 1 (`datasets/01_initial_case_study/`)

| Dataset | Cases ($N$) | TP / FP / TN / FN | Prec | Rec | Spec | $F_1$ | Plain Med [IQR] (ms) | Pipeline Med [IQR] (ms) | Check Med [IQR] (ms) | $O_{\text{build}}$ Med [IQR] (%) |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| Dataset 1: Initial Case Study | 10 | 6 / 0 / 4 / 0 | 1.000 | 1.000 | 1.000 | 1.000 | 4081.1 [670.3] | 4235.3 [403.9] | 6.34 [1.57] | 5.22% [1.73%] |

### 1b. Unmodified OSS Baseline (`datasets/02_unmodified_oss/`, Provenance-Separated)

| Cohort (Adjudication) | Cases ($N$) | Outcome Split | Specificity | Decode Med [IQR] (ms) | Check Med [IQR] (ms) | $R_2$ Med [IQR] (%) | Max Loop Configs |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| Confirmed Conforming Controls | 7 | TN=3 / FP=4 | 0.429 | 6.8 [15.4] | 2.52 [1.16] | 19.7% [11.2%] | 10 |
| Category D Repro Candidates [Unconfirmed] | 9 | Flagged=9 / Missed=0 | -- (unconfirmed) | 6.9 [24.9] | 2.31 [1.61] | 19.9% [19.4%] | 6 |

> **Dataset 2 Provenance Note:** Evaluated on cached upstream Clang AST JSONs (37 diagnostics total without repo-specific heuristics). Dataset 1 max loop configs = 2, Dataset 2 Controls = 10, Dataset 2 Candidates = 6. Category D candidates remain unconfirmed upstream and excluded from confirmed Recall.

## 2. Session Compiler Overhead (`.proto` `MethodOptions` $\rightarrow$ Dual `grpc.session.v1` FSMs)

| Protocol Schema | RPCs | Opt Lines | Compile Med [IQR] (ms) | Client $\|Q\| / \|\delta\|$ | Dual Server $\|Q\| / \|\delta\|$ |
| :--- | :---: | :---: | :---: | :---: | :---: |
| `handshake.proto` | 1 | 1 | 0.41 [0.01] | 6 / 6 | 6 / 6 |
| `config_stream.proto` | 1 | 1 | 0.45 [0.01] | 5 / 5 | 5 / 5 |
| `wenet.proto` | 1 | 1 | 0.62 [0.02] | 5 / 6 | 4 / 5 |
| `real_repos.proto` | 6 | 7 | 1.10 [0.01] | 28 / 31 | - / - |

## 3. Dataset 1 Breakdown (`datasets/01_initial_case_study/`, 10 Handlers)

| Case | SLOC | Annots | Plain Med [IQR] (ms) | Pipeline Med [IQR] (ms) | Check Med (ms) | $O_{\text{build}}$ (%) | Verdict | Diags |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| Ex1 Client Good | 63 | 0 | 4016.2 [14.3] | 4214.6 [128.5] | 5.72 | 5.17% [3.20%] | PASS (OK) | 0 |
| Ex1 Client Bad Swap | 27 | 0 | 3992.0 [3.2] | 4203.9 [77.9] | 6.11 | 5.27% [1.80%] | FAIL (OK) | 4 |
| Ex1 Client Bad Leak | 36 | 0 | 3972.8 [106.3] | 4195.1 [24.2] | 5.46 | 5.38% [3.27%] | FAIL (OK) | 3 |
| Ex1 Server Dual Good | 32 | 0 | 3972.7 [17.5] | 4179.4 [70.7] | 5.55 | 5.10% [0.36%] | PASS (OK) | 0 |
| Ex1 Server Bad Order | 17 | 0 | 4132.5 [507.0] | 4256.0 [258.7] | 6.68 | 5.66% [5.95%] | FAIL (OK) | 4 |
| Ex1 Server Missing Summ. | 24 | 0 | 4029.7 [53.0] | 4186.0 [68.3] | 4.87 | 3.44% [3.61%] | FAIL (OK) | 1 |
| Ex2 Client Good (oneof) | 56 | 0 | 5313.3 [2837.9] | 6931.1 [1982.8] | 9.72 | 6.91% [2.81%] | PASS (OK) | 0 |
| Ex2 Client Bad oneof | 28 | 0 | 5414.0 [1407.7] | 5465.4 [1286.1] | 9.52 | 14.14% [23.02%] | FAIL (OK) | 5 |
| Ex2 Client Bad PostClose | 34 | 0 | 4736.9 [463.8] | 4693.7 [354.3] | 7.33 | -1.95% [9.57%] | FAIL (OK) | 1 |
| Ex2 Server Dual Good | 35 | 0 | 4462.6 [77.3] | 4323.4 [84.7] | 6.57 | -3.12% [0.84%] | PASS (OK) | 0 |

## 4. Dataset 2 Breakdown (`datasets/02_unmodified_oss/`, 16 Targets)

| ID | Case | Adjudication | Spec | LOC | AST MB | Decode Med (ms) | Check Med (ms) | $R_2$ (%) | Verdict | Diags |
| :--- | :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `OSS-01` | grpc/grpc Intercept (CD-01) | Cat-D Unconf. | `custom` | 78 | 1.91 | 5.88 | 2.31 | 28.0% | FLAG-REPRO | 2 |
| `OSS-02` | arrow GrpcResultStream (CTL-01) | Conforming | `custom` | 29 | 2.80 | 7.91 | 2.61 | 25.1% | TN (PASS) | 0 |
| `OSS-03` | arrow ListFlights (CD-02/03) | Cat-D Unconf. | `custom` | 23 | 1.51 | 4.99 | 2.71 | 34.4% | FLAG-REPRO | 3 |
| `OSS-04` | arrow Authenticate (CD-05/06) | Cat-D Unconf. | `custom` | 25 | 1.02 | 2.88 | 1.40 | 33.0% | FLAG-REPRO | 7 |
| `OSS-05` | buildbox StageTree (CD-07) | Cat-D Unconf. | `custom` | 66 | 2.72 | 8.80 | 1.72 | 16.3% | FLAG-REPRO | 2 |
| `OSS-06` | wenet GrpcClient (CTL-04) | Conforming | `custom` | 26 | 1.07 | 3.61 | 0.89 | 19.7% | FP (FLAG) | 2 |
| `OSS-07` | wenet Server (CD-12) | Cat-D Unconf. | `custom` | 21 | 2.02 | 6.86 | 1.71 | 19.9% | FLAG-REPRO | 4 |
| `OSS-08` | triton Good (CTL-03) | Conforming | `custom` | 161 | 20.93 | 82.24 | 15.38 | 16.9% | TN (PASS) | 0 |
| `OSS-09` | triton Post-Stop (CD-11) | Cat-D Unconf. | `custom` | 161 | 20.93 | 78.85 | 10.44 | 12.3% | FLAG-REPRO | 2 |
| `OSS-10` | gcloud InsertObjectMedia | Conforming | `custom` | 81 | 2.24 | 6.77 | 2.52 | 27.5% | FP (FLAG) | 3 |
| `OSS-11` | gcloud UploadChunk | Conforming | `custom` | 69 | 1.93 | 5.55 | 2.05 | 26.9% | FP (FLAG) | 3 |
| `OSS-12` | arrow ListActions (CD-04/FP-01) | Cat-D Unconf. | `default-L1` | 19 | 0.57 | 3.20 | 1.85 | 37.2% | FLAG-REPRO | 3 |
| `OSS-13` | arrow DoFinish (CTL-01) | Conforming | `default-L1` | 36 | 1.25 | 6.14 | 0.85 | 12.7% | FP (FLAG) | 2 |
| `OSS-14` | buildbox upload(str) (CTL-02) | Conforming | `default-L1` | 67 | 9.25 | 34.58 | 2.65 | 7.1% | TN (PASS) | 0 |
| `OSS-15` | buildbox uploadFdRegion (CD-08) | Cat-D Unconf. | `default-L1` | 79 | 9.25 | 36.07 | 3.33 | 8.4% | FLAG-REPRO | 2 |
| `OSS-16` | buildbox download (CD-09) | Cat-D Unconf. | `default-L1` | 74 | 7.46 | 29.85 | 4.69 | 13.6% | FLAG-REPRO | 2 |
