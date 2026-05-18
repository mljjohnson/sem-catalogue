# Wrapper script that auto-refreshes AWS credentials before running Python scripts
# Usage: .\run_with_fresh_creds.ps1 <python_script> [args...]
# Example: .\run_with_fresh_creds.ps1 test_link_extraction_coverage.py 10

param(
    [Parameter(Mandatory=$true, Position=0)]
    [string]$ScriptName,
    
    [Parameter(ValueFromRemainingArguments=$true)]
    [string[]]$ScriptArgs
)

# Change to backend directory
$backendDir = Split-Path -Parent $MyInvocation.MyCommand.Path
Set-Location $backendDir

# Refresh AWS credentials
Write-Host ""
& .\refresh_aws_creds.ps1

if ($LASTEXITCODE -ne 0) {
    Write-Host "❌ Failed to refresh credentials. Exiting." -ForegroundColor Red
    exit 1
}

# Run the Python script with all arguments
Write-Host ""
Write-Host "🚀 Running: python $ScriptName $($ScriptArgs -join ' ')" -ForegroundColor Cyan
Write-Host ""

python $ScriptName @ScriptArgs

