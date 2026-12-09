#!/usr/bin/env bash
# Usage: run_all.sh <base worktree> <patched worktree>
# Alternates baseline and patched runs so both see the same machine load. Needs
# the images boom-astro/boom:tput-base and boom-astro/boom:tput-fixed.
d=$(cd "$(dirname "$0")" && pwd)
B=${1:?base worktree} F=${2:?patched worktree}
run() { echo "=== $1 $(date '+%H:%M:%S') load $(sysctl -n vm.loadavg)"; "$d/run_one.sh" "$@"; }
run base_10_c6_a  "$B" 10 4 10 6
run fixed_10_c6_a "$F" 10 4 10 6
run base_80_c6    "$B" 80 16 24 6
run fixed_80_c6   "$F" 80 16 24 6
run base_10_c6_b  "$B" 10 4 10 6
run fixed_10_c6_b "$F" 10 4 10 6
echo "=== done $(date '+%H:%M:%S')"
