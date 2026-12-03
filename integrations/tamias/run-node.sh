#!/bin/sh
set -eu
: "${TREE_CONFIG:?set TREE_CONFIG to a readable topology JSON path}"
[ "$#" -ge 1 ] || { printf '%s\n' 'usage: run-node.sh NODE_ID [--join IP:PORT]' >&2; exit 2; }
node_id=$1
shift
case "$#" in
  0) set -- ;;
  2) [ "$1" = '--join' ] || { printf '%s\n' 'usage: run-node.sh NODE_ID [--join IP:PORT]' >&2; exit 2; } ;;
  *) printf '%s\n' 'usage: run-node.sh NODE_ID [--join IP:PORT]' >&2; exit 2 ;;
esac
exec /opt/treereplication/bin/tree-server --config "$TREE_CONFIG" --id "$node_id" "$@"
