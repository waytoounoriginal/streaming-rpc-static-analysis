param(
    [string]$UpstreamRepo = "",
    [switch]$KeepBuild
)

$ErrorActionPreference = "Stop"
$PinnedTritonCommit = "13095d26b544a814d2b07f923d52e3d12eb859fa"
$env:PATH = "C:\msys64\ucrt64\bin;$env:PATH"

$ReproDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$ProtoDir = Join-Path $ReproDir "protos"
$BuildDir = Join-Path $env:TEMP ("triton_client_repro_" + [System.Guid]::NewGuid().ToString("N").Substring(0, 8))
$GenDir = Join-Path $BuildDir "gen"
$PatchedDir = Join-Path $BuildDir "patched_lib"
New-Item -ItemType Directory -Force -Path $GenDir, $PatchedDir | Out-Null

if ([string]::IsNullOrWhiteSpace($UpstreamRepo)) {
    $UpstreamRepo = Join-Path $BuildDir "upstream-triton-client"
    New-Item -ItemType Directory -Force -Path $UpstreamRepo | Out-Null
    & git -C $UpstreamRepo init | Out-Null
    & git -C $UpstreamRepo remote add origin "https://github.com/triton-inference-server/client.git"
    & git -C $UpstreamRepo sparse-checkout init --cone
    & git -C $UpstreamRepo sparse-checkout set "src/c++/library"
    & git -C $UpstreamRepo fetch --depth=1 --filter=blob:none origin $PinnedTritonCommit
    if ($LASTEXITCODE -ne 0) { throw "git fetch failed for triton-inference-server/client @ $PinnedTritonCommit" }
    & git -C $UpstreamRepo checkout --detach FETCH_HEAD
    if ($LASTEXITCODE -ne 0) { throw "git checkout failed for triton-inference-server/client @ $PinnedTritonCommit" }
}
$UpstreamLib = Join-Path $UpstreamRepo "src\c++\library"
if (-not (Test-Path (Join-Path $UpstreamLib "grpc_client.cc"))) {
    throw "Cannot find upstream Triton grpc_client.cc in $UpstreamLib"
}

# Prevent sandbox/system HTTP proxy environment variables from intercepting 127.0.0.1 loopback gRPC calls
foreach ($v in @("http_proxy", "https_proxy", "HTTP_PROXY", "HTTPS_PROXY", "grpc_proxy", "GRPC_PROXY", "all_proxy", "ALL_PROXY")) {
    Remove-Item "Env:$v" -ErrorAction SilentlyContinue
}
$env:no_proxy = "127.0.0.1,localhost"
$env:NO_PROXY = "127.0.0.1,localhost"

$OutputLog = New-Object System.Collections.Generic.List[string]
function Log-Line([string]$Line) {
    Write-Host $Line
    $OutputLog.Add($Line)
}

try {
    Log-Line "=== Environment ==="
    Log-Line ("g++: " + ((& g++ --version | Select-Object -First 1)))
    Log-Line ("protoc: " + (& protoc.exe --version))
    $grpcPc = Get-Content "C:\msys64\ucrt64\lib\pkgconfig\grpc++.pc" | Select-String "Version:"
    Log-Line ("grpc++: " + $grpcPc.Line.Trim())
    Log-Line ("Upstream commit: " + (& git -C $UpstreamRepo rev-parse --short HEAD))
    Log-Line ""

    # 1. Generate protobuf + gRPC C++ sources from official Triton schemas
    & protoc.exe "-I$ProtoDir" "--cpp_out=$GenDir" "--grpc_out=$GenDir" `
        "--plugin=protoc-gen-grpc=C:\msys64\ucrt64\bin\grpc_cpp_plugin.exe" `
        "$ProtoDir\model_config.proto" "$ProtoDir\grpc_service.proto"
    if ($LASTEXITCODE -ne 0) { throw "protoc failed" }

    $AbslLibs = @(Get-ChildItem "C:\msys64\ucrt64\lib\libabsl_*.dll.a" | ForEach-Object { "-l" + ($_.Name -replace '^lib(.*)\.dll\.a$', '$1') })

    function Build-ProtoObjects {
        & g++ -std=c++17 -O0 -g -DPROTOBUF_USE_DLLS "-I$GenDir" "-IC:\msys64\ucrt64\include" -c "$GenDir\model_config.pb.cc" -o "$GenDir\model_config.pb.o"
        if ($LASTEXITCODE -ne 0) { throw "model_config.pb.cc failed" }
        & g++ -std=c++17 -O0 -g -DPROTOBUF_USE_DLLS "-I$GenDir" "-IC:\msys64\ucrt64\include" -c "$GenDir\grpc_service.pb.cc" -o "$GenDir\grpc_service.pb.o"
        if ($LASTEXITCODE -ne 0) { throw "grpc_service.pb.cc failed" }
        & g++ -std=c++17 -O0 -g -DPROTOBUF_USE_DLLS "-I$GenDir" "-IC:\msys64\ucrt64\include" -c "$GenDir\grpc_service.grpc.pb.cc" -o "$GenDir\grpc_service.grpc.pb.o"
        if ($LASTEXITCODE -ne 0) { throw "grpc_service.grpc.pb.cc failed" }
    }

    function Build-ClientBinary([string]$LibSrcDir, [string]$OutExe) {
        & g++ -std=c++17 -O0 -g -DPROTOBUF_USE_DLLS "-I$LibSrcDir" "-I$GenDir" "-IC:\msys64\ucrt64\include" -c "$LibSrcDir\common.cc" -o "$BuildDir\common.o"
        if ($LASTEXITCODE -ne 0) { throw "common.cc failed" }
        & g++ -std=c++17 -O0 -g -DPROTOBUF_USE_DLLS "-I$LibSrcDir" "-I$GenDir" "-IC:\msys64\ucrt64\include" -c "$LibSrcDir\grpc_client.cc" -o "$BuildDir\grpc_client.o"
        if ($LASTEXITCODE -ne 0) { throw "grpc_client.cc failed" }
        & g++ -std=c++17 -O0 -g -DPROTOBUF_USE_DLLS "-I$LibSrcDir" "-I$GenDir" "-IC:\msys64\ucrt64\include" `
            "$ReproDir\triton_repro_test.cpp" `
            "$BuildDir\grpc_client.o" "$BuildDir\common.o" `
            "$GenDir\grpc_service.grpc.pb.o" "$GenDir\grpc_service.pb.o" "$GenDir\model_config.pb.o" `
            "-LC:\msys64\ucrt64\lib" `
            "-Wl,--start-group" -lgrpc++ -lgrpc -lgpr -lprotobuf @AbslLibs "-Wl,--end-group" `
            -o $OutExe
        if ($LASTEXITCODE -ne 0) { throw "link failed for $OutExe" }
    }

    function Run-Probe([string]$ExePath, [string]$Mode) {
        $StdoutFile = Join-Path $BuildDir "${Mode}_stdout.txt"
        $StderrFile = Join-Path $BuildDir "${Mode}_stderr.txt"
        $proc = Start-Process -FilePath $ExePath -ArgumentList $Mode -NoNewWindow -Wait -PassThru `
            -RedirectStandardOutput $StdoutFile -RedirectStandardError $StderrFile
        Log-Line ("--- Mode: $Mode | ExitCode: {0} (0x{0:X8}) ---" -f $proc.ExitCode)
        if (Test-Path $StdoutFile) {
            foreach ($l in (Get-Content $StdoutFile)) { Log-Line ("  stdout: " + $l) }
        }
        if (Test-Path $StderrFile) {
            foreach ($l in (Get-Content $StderrFile)) {
                Log-Line ("  stderr: " + $l)
                if ($l -match 'FaultRVA=(0x[0-9a-fA-F]+)') {
                    $resolved = & addr2line.exe -e $ExePath -f -C -p $Matches[1]
                    Log-Line ("  addr2line(FaultRVA): " + $resolved)
                }
                if ($l -match 'StackRVAs:(.*)$') {
                    $rvas = ($Matches[1].Trim() -split '\s+') | Where-Object { $_ -match '^0x14[0-9a-fA-F]+$' }
                    foreach ($rva in ($rvas | Select-Object -First 8)) {
                        $resolved = & addr2line.exe -e $ExePath -f -C -p $rva
                        Log-Line ("  addr2line(frame $rva): " + $resolved)
                    }
                }
            }
        }
        return $proc.ExitCode
    }

    Build-ProtoObjects

    Log-Line "=== PART A: UNMODIFIED UPSTREAM TRITON CLIENT ==="
    $UnpatchedExe = Join-Path $BuildDir "triton_unpatched.exe"
    Build-ClientBinary -LibSrcDir $UpstreamLib -OutExe $UnpatchedExe

    foreach ($m in @("0_baseline", "1_guards", "2a_zero", "2a_aa", "2b_after_stop", "2b_cancel_after_stop", "2d_inflight_cancel")) {
        $null = Run-Probe -ExePath $UnpatchedExe -Mode $m
    }

    Log-Line ""
    Log-Line "=== PART B: UNIFIED FIX (triton_client_fix.patch) ==="
    Copy-Item "$UpstreamLib\*" $PatchedDir -Force

    # Apply unified 4-defect fix (INC-02, CD-10, CD-11, INC-03) to temporary copy in $PatchedDir:
    # 1. grpc_client.h: bool enable_stream_stats_{false}; (INC-02)
    $HdrPath = Join-Path $PatchedDir "grpc_client.h"
    $HdrText = [System.IO.File]::ReadAllText($HdrPath)
    $HdrTarget = "  bool enable_stream_stats_;"
    $HdrRepl   = "  bool enable_stream_stats_{false};"
    if (-not $HdrText.Contains($HdrTarget)) { throw "Header target not found" }
    [System.IO.File]::WriteAllText($HdrPath, $HdrText.Replace($HdrTarget, $HdrRepl), [System.Text.UTF8Encoding]::new($false))

    # 2. grpc_client.cc: grpc_stream_.reset() + enable_stream_stats_ = false + timer queue drain
    #    in StopStream() (CD-11, INC-03), and active-stream guard in AsyncStreamInfer() (CD-10, CD-11)
    $CcPath = Join-Path $PatchedDir "grpc_client.cc"
    $CcText = [System.IO.File]::ReadAllText($CcPath)
    $NL = if ($CcText.Contains("`r`n")) { "`r`n" } else { "`n" }
    $StopTarget = "    stream_worker_.join();${NL}    stream_cancel_requested_.store(false, std::memory_order_release);"
    $StopRepl   = "    stream_worker_.join();${NL}    grpc_stream_.reset();${NL}    enable_stream_stats_ = false;${NL}    {${NL}      std::lock_guard<std::mutex> lock(stream_mutex_);${NL}      while (!ongoing_stream_request_timers_.empty()) {${NL}        ongoing_stream_request_timers_.pop();${NL}      }${NL}    }${NL}    stream_cancel_requested_.store(false, std::memory_order_release);"
    if (-not $CcText.Contains($StopTarget)) { throw "StopStream target not found" }
    $CcText = $CcText.Replace($StopTarget, $StopRepl)

    $InferTarget = "InferenceServerGrpcClient::AsyncStreamInfer(${NL}    const InferOptions& options, const std::vector<InferInput*>& inputs,${NL}    const std::vector<const InferRequestedOutput*>& outputs)${NL}{"
    $InferRepl   = "InferenceServerGrpcClient::AsyncStreamInfer(${NL}    const InferOptions& options, const std::vector<InferInput*>& inputs,${NL}    const std::vector<const InferRequestedOutput*>& outputs)${NL}{${NL}  if (!grpc_stream_ || !stream_worker_.joinable()) {${NL}    return Error(${NL}        `"Stream is not active; call StartStream() before AsyncStreamInfer().`");${NL}  }"
    if (-not $CcText.Contains($InferTarget)) { throw "AsyncStreamInfer target not found" }
    $CcText = $CcText.Replace($InferTarget, $InferRepl)
    [System.IO.File]::WriteAllText($CcPath, $CcText, [System.Text.UTF8Encoding]::new($false))

    # Save exact unified diff to triton_client_fix.patch in UTF-8 without BOM (LF line endings)
    $PatchPath = Join-Path $ReproDir "triton_client_fix.patch"
    Push-Location $UpstreamRepo
    try {
        $DiffH = (& git diff --no-index -- "src/c++/library/grpc_client.h" "$PatchedDir\grpc_client.h") `
            -replace '^diff --git .*', 'diff --git a/src/c++/library/grpc_client.h b/src/c++/library/grpc_client.h' `
            -replace '^--- .*', '--- a/src/c++/library/grpc_client.h' `
            -replace '^\+\+\+ .*', '+++ b/src/c++/library/grpc_client.h'
        $DiffC = (& git diff --no-index -- "src/c++/library/grpc_client.cc" "$PatchedDir\grpc_client.cc") `
            -replace '^diff --git .*', 'diff --git a/src/c++/library/grpc_client.cc b/src/c++/library/grpc_client.cc' `
            -replace '^--- .*', '--- a/src/c++/library/grpc_client.cc' `
            -replace '^\+\+\+ .*', '+++ b/src/c++/library/grpc_client.cc'
        $PatchLines = @($DiffH; $DiffC) | ForEach-Object { $_.TrimEnd("`r") }
        $PatchContent = ($PatchLines -join "`n") + "`n"
        [System.IO.File]::WriteAllText($PatchPath, $PatchContent, [System.Text.UTF8Encoding]::new($false))
    }
    finally {
        Pop-Location
    }

    # Verify patch encoding (no UTF-8 BOM) and clean application against pinned upstream 13095d2
    $PatchBytes = [System.IO.File]::ReadAllBytes($PatchPath)
    if ($PatchBytes.Length -ge 3 -and $PatchBytes[0] -eq 0xEF -and $PatchBytes[1] -eq 0xBB -and $PatchBytes[2] -eq 0xBF) {
        throw "triton_client_fix.patch unexpectedly contains a UTF-8 BOM"
    }
    Log-Line "Patch BOM check: UTF-8 without BOM (OK)"

    & git -C $UpstreamRepo apply --check $PatchPath
    if ($LASTEXITCODE -ne 0) { throw "git apply --check failed for $PatchPath" }
    Log-Line "git apply --check: PASS"

    $PatchedRepo = Join-Path $BuildDir "patched-triton-client"
    Copy-Item $UpstreamRepo $PatchedRepo -Recurse -Force
    & git -C $PatchedRepo apply $PatchPath
    if ($LASTEXITCODE -ne 0) { throw "git apply failed for $PatchPath" }
    $PatchedRepoLib = Join-Path $PatchedRepo "src\c++\library"

    $FixedExe = Join-Path $BuildDir "triton_fixed.exe"
    Build-ClientBinary -LibSrcDir $PatchedRepoLib -OutExe $FixedExe

    $PartBFailed = @()
    foreach ($m in @("0_baseline", "1_guards", "2a_zero", "2a_aa", "2b_after_stop", "2b_cancel_after_stop", "2d_inflight_cancel")) {
        $rc = Run-Probe -ExePath $FixedExe -Mode $m
        if ($rc -ne 0) { $PartBFailed += "$m($rc)" }
    }

    $OutputPath = Join-Path $ReproDir "TEST_OUTPUT.txt"
    [System.IO.File]::WriteAllText($OutputPath, (($OutputLog -join "`n") + "`n"), [System.Text.UTF8Encoding]::new($false))
    Write-Host "Wrote $OutputPath and $PatchPath"
    if ($PartBFailed.Count -gt 0) {
        throw ("Part B modes failed: " + ($PartBFailed -join ", "))
    }
}
finally {
    if (-not $KeepBuild -and (Test-Path $BuildDir)) {
        Remove-Item -Recurse -Force $BuildDir
    }
}
