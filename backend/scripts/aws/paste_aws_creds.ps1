# Quick script to paste AWS credentials from clipboard into .env
# After copying credentials from AWS console, just run this script

Write-Host "📋 AWS Credential Quick-Paste Script" -ForegroundColor Cyan
Write-Host ""
Write-Host "Instructions:" -ForegroundColor Yellow
Write-Host "1. Go to AWS Console > Get credentials for Enterprise_Crawler_S3_Access"
Write-Host "2. Click the 'Windows' tab"
Write-Host "3. Click the copy button (copies all 3 SET commands)"
Write-Host "4. Come back here and press Enter"
Write-Host ""

Read-Host "Press Enter once you've copied the credentials"

# Get clipboard content
$clipboard = Get-Clipboard -Raw

if (-not $clipboard) {
    Write-Host "❌ Clipboard is empty" -ForegroundColor Red
    exit 1
}

# Parse the SET commands
$accessKeyMatch = $clipboard -match 'SET AWS_ACCESS_KEY_ID=([^\s]+)'
$secretKeyMatch = $clipboard -match 'SET AWS_SECRET_ACCESS_KEY=([^\s]+)'
$sessionTokenMatch = $clipboard -match 'SET AWS_SESSION_TOKEN=([^\s]+)'

if ($accessKeyMatch) {
    $accessKey = $Matches[1]
} else {
    Write-Host "❌ Could not find AWS_ACCESS_KEY_ID in clipboard" -ForegroundColor Red
    exit 1
}

if ($secretKeyMatch) {
    $secretKey = $Matches[1]
} else {
    Write-Host "❌ Could not find AWS_SECRET_ACCESS_KEY in clipboard" -ForegroundColor Red
    exit 1
}

if ($sessionTokenMatch) {
    $sessionToken = $Matches[1]
} else {
    Write-Host "❌ Could not find AWS_SESSION_TOKEN in clipboard" -ForegroundColor Red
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
            $newLines += "AWS_ACCESS_KEY_ID=$accessKey"
            $foundKeys.AccessKey = $true
        }
        elseif ($line -match '^AWS_SECRET_ACCESS_KEY=') {
            $newLines += "AWS_SECRET_ACCESS_KEY=$secretKey"
            $foundKeys.SecretKey = $true
        }
        elseif ($line -match '^AWS_SESSION_TOKEN=') {
            $newLines += "AWS_SESSION_TOKEN=$sessionToken"
            $foundKeys.SessionToken = $true
        }
        else {
            $newLines += $line
        }
    }
    
    # If credentials weren't in file, add them
    if (-not $foundKeys.AccessKey) {
        $newLines += "AWS_ACCESS_KEY_ID=$accessKey"
    }
    if (-not $foundKeys.SecretKey) {
        $newLines += "AWS_SECRET_ACCESS_KEY=$secretKey"
    }
    if (-not $foundKeys.SessionToken) {
        $newLines += "AWS_SESSION_TOKEN=$sessionToken"
    }
    
    $newLines | Set-Content $envPath
    
    Write-Host ""
    Write-Host "✅ AWS credentials updated successfully!" -ForegroundColor Green
    Write-Host "   Access Key: $($accessKey.Substring(0,8))..." -ForegroundColor Gray
    Write-Host "   Valid for: ~8 hours (PIM session duration)" -ForegroundColor Gray
} else {
    Write-Host "❌ .env file not found at $envPath" -ForegroundColor Red
    exit 1
}

