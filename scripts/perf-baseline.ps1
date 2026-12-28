# 性能基准脚本：单机 + 集群，按序执行（两者有端口冲突，不能并行）
# Usage: pwsh -File scripts/perf-baseline.ps1
param(
    [switch]$SkipCluster,
    [string]$Tag = "baseline"
)

$ErrorActionPreference = "Continue"
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root

$results = @{}

function Write-Section($title) {
    Write-Host ""
    Write-Host "==================== $title ====================" -ForegroundColor Cyan
}

# ---------- 1. 单机 QoS 吞吐 ----------
Write-Section "单机 QoS 吞吐（$Tag）"
Write-Host "停止 Docker 集群以释放端口..."
docker compose -f docker/docker-compose.yml down 2>&1 | Out-Null
Start-Sleep -Seconds 3

$resultsDir = Join-Path $root "build\perf-baseline"
New-Item -ItemType Directory -Force -Path $resultsDir | Out-Null
$singleOut = Join-Path $resultsDir "perf-single-$Tag.txt"
& .\gradlew.bat test --tests "com.wind.taiyi.performance.MqttQosThroughputTest" --console=plain --no-daemon 2>&1 |
    Tee-Object -FilePath $singleOut | Out-Null

$singleLines = Get-Content $singleOut -ErrorAction SilentlyContinue |
    Select-String -Pattern "\[PERF\] MQTT QoS" | ForEach-Object { $_.Line.Trim() }
Write-Host "--- 单机结果 ---"
$singleLines | ForEach-Object { Write-Host $_ }
$results['single'] = $singleLines

# ---------- 2. 集群跨节点投递 ----------
if (-not $SkipCluster) {
    Write-Section "集群跨节点投递（$Tag）"
    Write-Host "构建镜像并启动集群..."
    & .\gradlew.bat shadowJar --console=plain --no-daemon 2>&1 | Out-Null
    Copy-Item "build\libs\taiyi-1.0.0-SNAPSHOT-all.jar" "taiyi-1.0.0-SNAPSHOT-all.jar" -Force
    docker build -f Dockerfile -t taiyi-mqtt-broker:local . 2>&1 | Out-Null
    docker compose -f docker/docker-compose.yml up -d 2>&1 | Out-Null
    Start-Sleep -Seconds 90

    $clusterOut = Join-Path $resultsDir "perf-cluster-$Tag.txt"
    & .\gradlew.bat clusterE2eTest --console=plain --no-daemon 2>&1 |
        Tee-Object -FilePath $clusterOut | Out-Null

    $clusterLines = Get-Content $clusterOut -ErrorAction SilentlyContinue |
        Select-String -Pattern "\[PERF\]" | ForEach-Object { $_.Line.Trim() }
    Write-Host "--- 集群结果 ---"
    $clusterLines | ForEach-Object { Write-Host $_ }
    $results['cluster'] = $clusterLines

    # event loop 阻塞与拓扑稳定性
    Write-Host "--- 稳定性指标 ---"
    foreach ($n in @("taiyi-node-1", "taiyi-node-2", "taiye-node-3", "taiyi-node-3")) {
        $blocked = (docker logs $n --since 10m 2>&1 | Select-String "has been blocked for" | Measure-Object).Count
        $topo = (docker logs $n --since 10m 2>&1 | Select-String "Topology was changed|has node left grid|Failed to start query" | Measure-Object).Count
        if ($blocked -gt 0 -or $topo -gt 0) {
            Write-Host "$n : eventLoopBlocked=$blocked topologyErrors=$topo" -ForegroundColor Yellow
        }
    }
    Write-Host "（无输出表示 event loop 阻塞与拓扑错误均为 0）"
}

# ---------- 3. 汇总 ----------
Write-Section "汇总（$Tag）"
$results.GetEnumerator() | ForEach-Object {
    Write-Host "[$($_.Key)]"
    $_.Value | ForEach-Object { Write-Host "  $_" }
}
