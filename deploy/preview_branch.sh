#!/usr/bin/env bash
# Run a branch of the market site next to the live one, to look at it before it goes live.
#
# The preview uses the live data read-only and can't see .env, so it can't change anything:
# no data writes, no Discord, no Google sign-in (the admin pages say you're signed out).
# It answers on the LAN at http://<this machine>:PORT/ (default 8095), so a phone on the home
# Wi-Fi can open it too. Nothing outside the LAN reaches it: only port 8001 goes through the
# tunnel. Stop it when done; it doesn't restart after a reboot.
#
# Usage:
#   deploy/preview_branch.sh <branch or commit> [port]   start, or move the preview to another branch
#   deploy/preview_branch.sh --stop                      stop it
#
# The code is a detached worktree at PREVIEW_DIR (default ~/poke6s-preview) of the repo folder,
# so the branch only needs to be committed in /opt/pokemon-momentum, not pushed.
set -euo pipefail

REPO=/opt/pokemon-momentum
PREVIEW="${PREVIEW_DIR:-$HOME/poke6s-preview}"
NAME=pm-preview
IMAGE=pokemon-momentum-pokemon-momentum   # the live site's image (docker-compose names it)

if [ "${1:-}" = --stop ]; then
  docker rm -f "$NAME" >/dev/null 2>&1 && echo "Preview stopped." || echo "No preview was running."
  exit 0
fi
REF="${1:?Usage: deploy/preview_branch.sh <branch or commit> [port] | --stop}"
PORT="${2:-8095}"

if [ ! -e "$PREVIEW/.git" ]; then
  git -C "$REPO" worktree add -q --detach "$PREVIEW" "$REF"
else
  git -C "$PREVIEW" checkout -q --detach "$REF"
fi
docker rm -f "$NAME" >/dev/null 2>&1 || true
# Mount points for the folders below (logs, output and secrets are git-ignored, so a fresh
# checkout lacks them, and the code is mounted read-only).
mkdir -p "$PREVIEW/logs" "$PREVIEW/output" "$PREVIEW/secrets" "$PREVIEW/data"
touch "$PREVIEW/.env"   # empty and git-ignored; the real .env is never mounted

# Same command and image as the live site. Only the code differs; data, placeholders and
# output are the live folders, read-only. .env is hidden, so no secrets reach the branch.
docker run -d --rm --name "$NAME" --user "$(id -u):$(id -g)" \
  -e PYTHONDONTWRITEBYTECODE=1 -e HOME=/tmp \
  -v "$PREVIEW:/app:ro" \
  -v "$REPO/data:/app/data:ro" \
  -v "$REPO/output:/app/output:ro" \
  -v "$REPO/TCG Placeholders:/app/TCG Placeholders:ro" \
  -v /dev/null:/app/.env:ro \
  --tmpfs /app/logs --tmpfs /app/secrets \
  -w /app -p "$PORT:8001" "$IMAGE" \
  python -m uvicorn scripts.dashboards.api:app --host 0.0.0.0 --port 8001 >/dev/null

for _ in $(seq 1 60); do
  if curl -fsS -o /dev/null "http://127.0.0.1:$PORT/health" 2>/dev/null; then
    lan_ip="$(hostname -I | awk '{print $1}')"
    echo "Preview of $(git -C "$PREVIEW" log -1 --format='%h %s')"
    echo "  http://$lan_ip:$PORT/   (stop with: deploy/preview_branch.sh --stop)"
    exit 0
  fi
  sleep 1
done
echo "The preview did not answer within 60 s: docker logs $NAME" >&2
exit 1
