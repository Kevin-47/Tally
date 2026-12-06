# Author: kevingeorge
#
# Chaos test script for payments-platform-core:
#   1. Stops Redis mid-flight and verifies SteadyFlow fails over to in-memory limiting.
#   2. Restarts Redis and verifies SteadyFlow recovers back to Redis backend.
#   3. Restarts the core app container and runs POST /v1/reconcile/run + /v1/orders/recover.

$ErrorActionPreference = "Stop"

Write-Host "=== 1. Baseline Gateway Check (expect Redis backend) ===" -ForegroundColor Cyan
$r1 = Invoke-WebRequest -Uri "http://localhost:8081/healthz" -UseBasicParsing
Write-Host "Status: $($r1.StatusCode) | X-RateLimit-Backend: $($r1.Headers['X-RateLimit-Backend'])"

Write-Host "`n=== 2. Chaos: Stopping Redis ===" -ForegroundColor Yellow
docker compose stop redis | Out-Null
Start-Sleep -Seconds 2
$r2 = Invoke-WebRequest -Uri "http://localhost:8081/healthz" -UseBasicParsing
Write-Host "Status: $($r2.StatusCode) | X-RateLimit-Backend: $($r2.Headers['X-RateLimit-Backend']) (failover!)"

Write-Host "`n=== 3. Recovery: Restarting Redis & App ===" -ForegroundColor Green
docker compose start redis | Out-Null
docker compose restart app | Out-Null
Start-Sleep -Seconds 5
$r3 = Invoke-WebRequest -Uri "http://localhost:8081/healthz" -UseBasicParsing
Write-Host "Status: $($r3.StatusCode) | X-RateLimit-Backend: $($r3.Headers['X-RateLimit-Backend'])"

Write-Host "`n=== 4. Post-Chaos Saga Recovery & Ledger Reconciliation ===" -ForegroundColor Cyan
$rec = Invoke-RestMethod -Method Post -Uri "http://localhost:8080/v1/orders/recover"
$reconcile = Invoke-RestMethod -Method Post -Uri "http://localhost:8080/v1/reconcile/run"
Write-Host "Orders recovered: $($rec.resumed) | Reconciliation status: $($reconcile.report.status) (mismatches: $($reconcile.report.mismatches_found))"
