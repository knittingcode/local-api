#!/bin/sh
set -eu
umask 077

if [ "$#" -lt 1 ]; then
    echo "Usage: $0 ENGINE [BUNDLE [--alias] [--scope SCOPE ...]]" >&2
    exit 2
fi
source=$1
shift
bindir="${XDG_BIN_HOME:-$HOME/.local/bin}"
config="${XDG_CONFIG_HOME:-$HOME/.config}"
unitdir="$config/systemd/user"
mkdir -p "$bindir" "$unitdir"

temporary=$(mktemp "$bindir/.local-api.XXXXXX")
unit=$(mktemp "$unitdir/.local-api.service.XXXXXX")
trap 'rm -f -- "$temporary" "$unit"' EXIT HUP INT TERM
install -m 755 -- "$source" "$temporary"
mv -fT -- "$temporary" "$bindir/local-api"
binary="$bindir/local-api"
"$binary" init

if [ "$#" -gt 0 ]; then
    "$binary" plugins install "$@"
fi

# Use an absolute, escaped executable path for systemd's command parser.
escaped=$(printf '%s' "$binary" | sed 's/[\\"]/\\&/g; s/%/%%/g; s/\$/$$/g')
cat > "$unit" <<UNIT
[Unit]
Description=Local API engine

[Service]
Type=exec
EnvironmentFile=-%E/local-api/service.env
ExecStart="$escaped" serve
Restart=on-failure
RestartSec=2
TimeoutStopSec=10
UMask=0077
NoNewPrivileges=yes
KillMode=control-group

[Install]
WantedBy=default.target
UNIT
chmod 644 "$unit"
mv -fT -- "$unit" "$unitdir/local-api.service"
systemctl --user daemon-reload
systemctl --user enable local-api.service
systemctl --user restart local-api.service

attempt=0
while [ "$attempt" -lt 30 ]; do
    status=$("$binary" status 2>/dev/null || :)
    if [ -n "$status" ]; then
        port=$(printf '%s' "$status" | python3 -c 'import json,sys; print(json.load(sys.stdin)["port"])')
        if curl --noproxy '*' --fail --silent --max-time 1 "http://127.0.0.1:$port/health"; then
            printf '\n'
            exit 0
        fi
    fi
    attempt=$((attempt + 1))
    sleep 1
done
echo "Health verification failed. Run journalctl --user -u local-api.service." >&2
exit 1
