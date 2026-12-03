#!/bin/sh
set -eu

if [ "$#" -ne 0 ]; then
    echo "Usage: $0" >&2
    exit 2
fi
bindir="${XDG_BIN_HOME:-$HOME/.local/bin}"
config="${XDG_CONFIG_HOME:-$HOME/.config}"
unit="$config/systemd/user/local-api.service"
if [ -f "$unit" ]; then
    systemctl --user disable --now local-api.service
    rm -f -- "$unit"
    systemctl --user daemon-reload
fi
rm -f -- "$bindir/local-api"
