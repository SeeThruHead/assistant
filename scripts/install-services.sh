#!/usr/bin/env bash
set -euo pipefail

repo=$(cd "$(dirname "$0")/.." && pwd)
units="$HOME/.config/systemd/user"
token_file="$HOME/.config/sth-pocket/assistant-token"

mkdir -p "$units" "$HOME/.local/share/sth-pocket/server" "$HOME/.local/share/sth-pocket/assistant" "$(dirname "$token_file")"

render() {
  sed "s|@REPO@|$repo|g" "$repo/deploy/systemd/$1" > "$units/$1"
}

render sth-pocket-server.service
render sth-pocket-assistant.service

if [ ! -s "$token_file" ]; then
  minted=$(cd "$repo/apps/server" && POCKET_DB="$HOME/.local/share/sth-pocket/server/pocket.sqlite" bun run token:new agent assistant 2>/dev/null)
  (umask 077 && printf '%s\n' "${minted%%$'\n'*}" > "$token_file")
fi

systemctl --user daemon-reload
systemctl --user enable --now sth-pocket-server.service sth-pocket-assistant.service
systemctl --user restart sth-pocket-server.service sth-pocket-assistant.service
systemctl --user --no-pager status sth-pocket-server.service sth-pocket-assistant.service | head -30
