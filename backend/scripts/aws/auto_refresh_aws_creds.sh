#!/usr/bin/env bash
#
# AWS SSO credential auto-refresh — WSL/Linux edition.
#
# The Windows-side AWS CLI (aws.exe) owns the `forbes` SSO profile; this script
# uses it to mint short-lived credentials, then writes AWS_ACCESS_KEY_ID /
# AWS_SECRET_ACCESS_KEY / AWS_SESSION_TOKEN into backend/.env (which lives on the
# WSL filesystem, so bash does the file I/O — not PowerShell over a UNC path).
#
# Runs an initial refresh, then loops every REFRESH_MINUTES (default 50).
# Ctrl+C to stop. Designed to be launched from anywhere via the `s3creds` alias
# (see install_alias below) — no need to cd into the repo.
#
# Usage:
#   backend/scripts/aws/auto_refresh_aws_creds.sh            # run the loop
#   backend/scripts/aws/auto_refresh_aws_creds.sh --once     # single refresh
#   backend/scripts/aws/auto_refresh_aws_creds.sh --install-alias  # add `s3creds`

set -uo pipefail

PROFILE="${AWS_PROFILE_NAME:-forbes}"
REFRESH_MINUTES="${REFRESH_MINUTES:-50}"

# Resolve repo paths from this script's location, so it works from any cwd.
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BACKEND_DIR="$(cd "$SCRIPT_DIR/../.." && pwd)"
ENV_FILE="$BACKEND_DIR/.env"

AWS_EXE="$(command -v aws.exe || true)"
if [[ -z "$AWS_EXE" ]]; then
  # Fall back to the standard AWSCLIV2 install path on the Windows host.
  if [[ -x "/mnt/c/Program Files/Amazon/AWSCLIV2/aws.exe" ]]; then
    AWS_EXE="/mnt/c/Program Files/Amazon/AWSCLIV2/aws.exe"
  else
    echo "ERROR: aws.exe not found on PATH or at the standard AWSCLIV2 location." >&2
    echo "       Install the Windows AWS CLI v2, or adjust AWS_EXE in this script." >&2
    exit 1
  fi
fi

ts() { date '+%H:%M:%S'; }

refresh_once() {
  echo "[$(ts)] Refreshing AWS credentials (profile: $PROFILE)..."

  # Ensure the SSO session is valid; opens a browser on first run / after expiry.
  if ! "$AWS_EXE" sso login --profile "$PROFILE" >/dev/null 2>&1; then
    echo "[$(ts)] SSO login failed — authenticate in the browser, then retry." >&2
    return 1
  fi

  local creds_json
  creds_json="$("$AWS_EXE" configure export-credentials --profile "$PROFILE" 2>/dev/null)"
  if [[ -z "$creds_json" ]]; then
    echo "[$(ts)] Failed to export credentials." >&2
    return 1
  fi

  # Parse the JSON with python3 (no jq dependency).
  local parsed
  parsed="$(printf '%s' "$creds_json" | python3 -c '
import json, sys
d = json.load(sys.stdin)
ak = d.get("AccessKeyId", "")
sk = d.get("SecretAccessKey", "")
st = d.get("SessionToken", "")
exp = d.get("Expiration", "")
if not ak:
    sys.exit(1)
print(ak); print(sk); print(st); print(exp)
')"
  if [[ $? -ne 0 || -z "$parsed" ]]; then
    echo "[$(ts)] Could not parse exported credentials." >&2
    return 1
  fi

  local ak sk st exp
  ak="$(sed -n '1p' <<<"$parsed")"
  sk="$(sed -n '2p' <<<"$parsed")"
  st="$(sed -n '3p' <<<"$parsed")"
  exp="$(sed -n '4p' <<<"$parsed")"

  if [[ ! -f "$ENV_FILE" ]]; then
    echo "[$(ts)] .env not found at $ENV_FILE" >&2
    return 1
  fi

  # Rewrite the three AWS_* lines in place (atomic via temp file).
  # Other lines are preserved verbatim; missing keys are appended.
  AK="$ak" SK="$sk" ST="$st" python3 - "$ENV_FILE" <<'PY'
import os, sys
path = sys.argv[1]
vals = {
    "AWS_ACCESS_KEY_ID": os.environ["AK"],
    "AWS_SECRET_ACCESS_KEY": os.environ["SK"],
    "AWS_SESSION_TOKEN": os.environ["ST"],
}
with open(path, "r", encoding="utf-8") as f:
    lines = f.read().splitlines()
seen = set()
out = []
for line in lines:
    key = line.split("=", 1)[0] if "=" in line else None
    if key in vals:
        out.append(f"{key}={vals[key]}")
        seen.add(key)
    else:
        out.append(line)
for key, val in vals.items():
    if key not in seen:
        out.append(f"{key}={val}")
tmp = path + ".tmp"
with open(tmp, "w", encoding="utf-8") as f:
    f.write("\n".join(out) + "\n")
os.replace(tmp, path)
PY

  echo "[$(ts)] Credentials written to backend/.env. Expires: ${exp:-unknown}"
  return 0
}

install_alias() {
  local shell_rc="$HOME/.bashrc"
  [[ -n "${ZSH_VERSION:-}" ]] && shell_rc="$HOME/.zshrc"
  local line="alias s3creds='$SCRIPT_DIR/auto_refresh_aws_creds.sh'"
  if grep -qF "auto_refresh_aws_creds.sh'" "$shell_rc" 2>/dev/null; then
    echo "Alias already present in $shell_rc"
  else
    printf '\n# sem-catalogue: AWS SSO credential auto-refresh (run from anywhere)\n%s\n' "$line" >> "$shell_rc"
    echo "Added 's3creds' alias to $shell_rc"
  fi
  echo "Open a new shell (or 'source $shell_rc'), then run: s3creds"
}

case "${1:-}" in
  --once)
    refresh_once
    ;;
  --install-alias)
    install_alias
    ;;
  *)
    chmod +x "$SCRIPT_DIR/auto_refresh_aws_creds.sh" 2>/dev/null || true
    if ! refresh_once; then
      echo "Initial refresh failed; check SSO config: aws.exe configure sso --profile $PROFILE" >&2
      exit 1
    fi
    echo "Auto-refresh running — every ${REFRESH_MINUTES} min. Ctrl+C to stop."
    while true; do
      sleep "$((REFRESH_MINUTES * 60))"
      refresh_once || echo "[$(ts)] Refresh failed; retrying in ${REFRESH_MINUTES} min." >&2
    done
    ;;
esac
