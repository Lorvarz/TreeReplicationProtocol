#!/bin/sh
set -eu
: "${TREE_CONFIG:?set TREE_CONFIG to a readable topology JSON path}"
[ "$#" -ge 1 ] || { printf '%s\n' 'usage: run-client.sh CLIENT_ID [--root NODE_OR_IP:PORT] [--leaf NODE_ID]... [--callback IP:PORT]' >&2; exit 2; }
client_id=$1
shift
exec /opt/treereplication/bin/tree-client --config "$TREE_CONFIG" --id "$client_id" "$@"
