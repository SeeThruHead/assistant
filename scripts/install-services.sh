#!/usr/bin/env bash
set -euo pipefail

repo=$(cd "$(dirname "$0")/.." && pwd)
units="$HOME/.config/systemd/user"
token_file="$HOME/.config/sth-pocket/assistant-token"

if [ ! -s "$token_file" ]; then
  echo "missing $token_file: mint it on the pocket server (bun run token:new agent assistant in sth-pocket's apps/server) and write the printed token there, mode 600" >&2
  exit 1
fi

mkdir -p "$units" "$HOME/.local/share/sth-pocket/assistant"

sed "s|@REPO@|$repo|g" "$repo/deploy/systemd/assistant.service" > "$units/assistant.service"

systemctl --user daemon-reload
systemctl --user enable --now assistant.service
systemctl --user restart assistant.service
systemctl --user --no-pager status assistant.service | head -15
