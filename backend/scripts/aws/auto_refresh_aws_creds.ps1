# AWS SSO Credential Auto-Refresh Background Service
# This script runs in the background and refreshes credentials every 50 minutes

param(
    [string]$Profile = "forbes",
    [int]$RefreshIntervalMinutes = 50
)

$ErrorActionPreference = "Stop"

# Change to backend directory
# Change to backend directory
$scriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$backendDir = (Get-Item $scriptDir).Parent.Parent.FullName
Set-Location $backendDir

Write-Host "🔄 AWS Credential Auto-Refresh Service" -ForegroundColor Cyan
Write-Host "   Profile: $Profile" -ForegroundColor Gray
Write-Host "   Refresh interval: $RefreshIntervalMinutes minutes" -ForegroundColor Gray
Write-Host "   Press Ctrl+C to stop" -ForegroundColor Yellow
Write-Host ""

function Refresh-AWSCredentials {
    param([string]$ProfileName)
    
    try {
        Write-Host "[$(Get-Date -Format 'HH:mm:ss')] 🔄 Refreshing credentials..." -ForegroundColor Cyan
        
        # Check SSO session (this will prompt for login if needed)
        $loginResult = aws sso login --profile $ProfileName 2>&1
        
        if ($LASTEXITCODE -ne 0) {
            Write-Host "[$(Get-Date -Format 'HH:mm:ss')] ⚠️  SSO login required - please authenticate in browser" -ForegroundColor Yellow
            return $false
        }
        
        # Export credentials
        $creds = aws configure export-credentials --profile $ProfileName | ConvertFrom-Json
        
        if (-not $creds -or -not $creds.AccessKeyId) {
            Write-Host "[$(Get-Date -Format 'HH:mm:ss')] ❌ Failed to export credentials" -ForegroundColor Red
            return $false
        }
        
        # Update .env file
        $envPath = Join-Path $backendDir ".env"
        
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
            
            # Add missing keys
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
            
            # Calculate expiration
            $expiresAt = [DateTime]$creds.Expiration
            $timeUntilExpiry = $expiresAt - (Get-Date)
            
            Write-Host "[$(Get-Date -Format 'HH:mm:ss')] ✅ Credentials refreshed" -ForegroundColor Green
            Write-Host "   Expires: $($expiresAt.ToString('HH:mm:ss'))" -ForegroundColor Gray
            Write-Host "   Valid for: $([Math]::Round($timeUntilExpiry.TotalMinutes)) minutes" -ForegroundColor Gray
            Write-Host "   Next refresh: $($(Get-Date).AddMinutes($RefreshIntervalMinutes).ToString('HH:mm:ss'))" -ForegroundColor Gray
            
            return $true
        }
        else {
            Write-Host "[$(Get-Date -Format 'HH:mm:ss')] ❌ .env file not found" -ForegroundColor Red
            return $false
        }
    }
    catch {
        Write-Host "[$(Get-Date -Format 'HH:mm:ss')] ❌ Error: $_" -ForegroundColor Red
        return $false
    }
}

# Initial refresh
$success = Refresh-AWSCredentials -ProfileName $Profile

if (-not $success) {
    Write-Host ""
    Write-Host "⚠️  Initial credential refresh failed. Please check your AWS SSO configuration." -ForegroundColor Yellow
    Write-Host "   Run: aws configure sso --profile $Profile" -ForegroundColor Gray
    exit 1
}

Write-Host ""
Write-Host "✅ Service started - credentials will auto-refresh every $RefreshIntervalMinutes minutes" -ForegroundColor Green
Write-Host ""

# Background loop
$refreshIntervalSeconds = $RefreshIntervalMinutes * 60

while ($true) {
    Start-Sleep -Seconds $refreshIntervalSeconds
    
    Write-Host ""
    $success = Refresh-AWSCredentials -ProfileName $Profile
    
    if (-not $success) {
        Write-Host "⚠️  Refresh failed - will retry in $RefreshIntervalMinutes minutes" -ForegroundColor Yellow
    }
}

