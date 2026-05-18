# Start AWS credential auto-refresh service in background

$scriptPath = Join-Path $PSScriptRoot "auto_refresh_aws_creds.ps1"

Write-Host "🚀 Starting AWS credential auto-refresh service..." -ForegroundColor Cyan
Write-Host ""

# Start in new PowerShell window (stays open, can be minimized)
Start-Process powershell -ArgumentList "-NoExit", "-File", "`"$scriptPath`""

Write-Host "✅ Service started in new window" -ForegroundColor Green
Write-Host "   The service will refresh credentials every 50 minutes" -ForegroundColor Gray
Write-Host "   You can minimize the window - it will keep running" -ForegroundColor Gray
Write-Host "   Close the window to stop the service" -ForegroundColor Gray

