#!/bin/bash
# Usage: git-bench.sh [--strace <out-dir>] [--back <n>] [--settle <secs>] <source-repo> <dir> [<dir>...]
#
# Times a fixed list of git commands in a fresh clone of <source-repo> under
# each <dir>, and prints one tab-separated line per command:
#   <run id> <dir> <step> <seconds>
# Give a directory on a HopsFS mount and one on local disk to compare them.
#
# <source-repo> is cloned once to a bare repository in a local temporary
# directory, and every <dir> clones from that, so neither the network nor the
# source's own file system is in the numbers.
#
#   --strace <out-dir>  run each git command under strace -f -c and write its
#                       syscall summary to <out-dir>/<dir index>.<step>.strace.
#                       strace slows the commands down: do not compare these
#                       timings with a run without it.
#   --back <n>          how many first-parent commits behind HEAD the "old"
#                       commit of the checkout and rebase steps is (default
#                       50; the root commit when history is shorter)
#   --settle <secs>     adds a second status after waiting this long, to see
#                       it once the mount's cached attributes have expired
#                       (cacheListingAttrsSecs is 60 by default)
#
# Before each step the script stats <dir>/.git-bench.<run id>.<step>, which
# does not exist. On a HopsFS mount that failed lookup is logged with its
# path, so git-bench-report.py can split the mount's log by step.

set -euo pipefail
export LC_ALL=C

STRACE_DIR=
BACK=50
SETTLE=0
while [ $# -gt 0 ]; do
  case "$1" in
    --strace) STRACE_DIR=$2; shift 2 ;;
    --back) BACK=$2; shift 2 ;;
    --settle) SETTLE=$2; shift 2 ;;
    -h|--help) sed -n '2,/^$/p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
    --) shift; break ;;
    -*) echo "$0: unknown option $1" >&2; exit 2 ;;
    *) break ;;
  esac
done
if [ $# -lt 2 ]; then
  sed -n '2,/^$/p' "$0" | sed 's/^# \{0,1\}//' >&2
  exit 2
fi
SOURCE=$1
shift

RUN_ID="$(date +%Y%m%d%H%M%S)-$$"
TMP_DIR="$(mktemp -d)"
trap 'rm -rf "$TMP_DIR"' EXIT
[ -z "$STRACE_DIR" ] || mkdir -p "$STRACE_DIR"

# The same git behaviour whatever the caller's configuration. gc.auto=0:
# an automatic gc would land in whichever step happened to trigger it.
export GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1
export GIT_CONFIG_COUNT=5
export GIT_CONFIG_KEY_0=user.name GIT_CONFIG_VALUE_0=git-bench
export GIT_CONFIG_KEY_1=user.email GIT_CONFIG_VALUE_1=git-bench@localhost
export GIT_CONFIG_KEY_2=safe.directory GIT_CONFIG_VALUE_2='*'
export GIT_CONFIG_KEY_3=gc.auto GIT_CONFIG_VALUE_3=0
export GIT_CONFIG_KEY_4=advice.detachedHead GIT_CONFIG_VALUE_4=false

BARE="$TMP_DIR/source.git"
git clone -q --bare "$SOURCE" "$BARE"
BRANCH="$(git -C "$BARE" symbolic-ref --short HEAD)"
OLD="$(git -C "$BARE" rev-list --first-parent --skip="$BACK" -n 1 HEAD)"
[ -n "$OLD" ] || OLD="$(git -C "$BARE" rev-list --max-parents=0 HEAD | tail -n 1)"

mark() {
  stat "$dir/.git-bench.$RUN_ID.$1" >/dev/null 2>&1 || true
}

# step <name> <command...>: marks, runs and times the command. A shell
# function is run as is, without strace.
step() {
  local name=$1 start end micros
  shift
  mark "$name"
  start=$EPOCHREALTIME
  if [ -n "$STRACE_DIR" ] && ! declare -F "$1" >/dev/null; then
    strace -f -c -o "$STRACE_DIR/$index.$name.strace" "$@" >/dev/null
  else
    "$@" >/dev/null
  fi
  end=$EPOCHREALTIME
  micros=$(( ${end/./} - ${start/./} ))
  printf '%s\t%s\t%s\t%d.%06d\n' "$RUN_ID" "$dir" "$name" $((micros / 1000000)) $((micros % 1000000))
}

edit_files() {
  local file
  git -C "$repo" ls-files | head -n 20 | while IFS= read -r file; do
    echo "git-bench $RUN_ID" >> "$repo/$file"
  done
}

index=0
for dir in "$@"; do
  index=$((index + 1))
  mkdir -p "$dir"
  repo="$dir/git-bench-$RUN_ID"

  step clone git clone -q "$BARE" "$repo"
  step status git -C "$repo" status --porcelain
  if [ "$SETTLE" -gt 0 ]; then
    mark settle
    sleep "$SETTLE"
    step status-settled git -C "$repo" status --porcelain
  fi
  step edit edit_files
  step add git -C "$repo" add -A
  step commit git -C "$repo" commit -q -m "git-bench $RUN_ID"
  step checkout-old git -C "$repo" checkout -q "$OLD"
  step checkout-back git -C "$repo" checkout -q "$BRANCH"
  step log git -C "$repo" log --stat -n 200

  mark rebase-setup
  git -C "$repo" checkout -q -b git-bench-side "$OLD"
  echo "git-bench $RUN_ID" > "$repo/git-bench-side.txt"
  git -C "$repo" add git-bench-side.txt
  git -C "$repo" commit -q -m "git-bench side $RUN_ID"
  step rebase git -C "$repo" rebase -q "$BRANCH"

  step gc git -C "$repo" gc -q
  step fsck git -C "$repo" fsck --no-progress
  step rm rm -rf "$repo"
  mark end
done
