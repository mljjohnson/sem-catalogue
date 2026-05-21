# AWS SSO Credential Auto-Refresh Script
# This script logs into AWS SSO and updates backend\.env with fresh credentials

param(
    [string]$Profile = "forbes"
)

Write-Host "🔄 Refreshing AWS SSO credentials..." -ForegroundColor Cyan

# Login to AWS SSO (opens browser if session expired)
Write-Host "   Checking AWS SSO session..." -ForegroundColor Gray
aws sso login --profile $Profile

if ($LASTEXITCODE -ne 0) {
    Write-Host "❌ AWS SSO login failed" -ForegroundColor Red
    exit 1
}

# Export credentials to JSON
Write-Host "   Exporting credentials..." -ForegroundColor Gray
$creds = aws configure export-credentials --profile $Profile | ConvertFrom-Json

if (-not $creds) {
    Write-Host "❌ Failed to export credentials" -ForegroundColor Red
    exit 1
}

# Update .env file
$backendRoot = (Get-Item $PSScriptRoot).Parent.Parent.FullName
$envPath = Join-Path $backendRoot ".env"

if (Test-Path $envPath) {
    $envLines = Get-Content $envPath
    $newLines = @()
    $foundKeys = @{
        AccessKey = $false
        SecretKey = $false
        SessionToken = $false
    }
    
    foreach ($line in $envLines) {
        if ($line -match '^AWS_ACCESS_KEY_ID=') {
            $newLines += "AWS_ACCESS_KEY_ID=$($creds.AccessKeyId)"
            $foundKeys.AccessKey = $true
        }
        elseif ($line -match '^AWS_SECRET_ACCESS_KEY=') {
            $newLines += "AWS_SECRET_ACCESS_KEY=$($creds.SecretAccessKey)"
            $foundKeys.SecretKey = $true
        }
        elseif ($line -match '^AWS_SESSION_TOKEN=') {
            $newLines += "AWS_SESSION_TOKEN=$($creds.SessionToken)"
            $foundKeys.SessionToken = $true
        }
        else {
            $newLines += $line
        }
    }
    
    # If credentials weren't in file, add them
    if (-not $foundKeys.AccessKey) {
        $newLines += "AWS_ACCESS_KEY_ID=$($creds.AccessKeyId)"
    }
    if (-not $foundKeys.SecretKey) {
        $newLines += "AWS_SECRET_ACCESS_KEY=$($creds.SecretAccessKey)"
    }
    if (-not $foundKeys.SessionToken) {
        $newLines += "AWS_SESSION_TOKEN=$($creds.SessionToken)"
    }
    
    $newLines | Set-Content $envPath
    
    # Calculate expiration time
    $expiresAt = [DateTime]$creds.Expiration
    $timeUntilExpiry = $expiresAt - (Get-Date)
    
    Write-Host "✅ AWS credentials refreshed successfully!" -ForegroundColor Green
    Write-Host "   Expires at: $($expiresAt.ToString('yyyy-MM-dd HH:mm:ss'))" -ForegroundColor Gray
    Write-Host "   Time until expiry: $([Math]::Round($timeUntilExpiry.TotalHours, 1)) hours" -ForegroundColor Gray
} else {
    Write-Host "❌ .env file not found at $envPath" -ForegroundColor Red
    exit 1
}

