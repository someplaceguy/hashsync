#!/usr/bin/env bash
#
# Copyright 2026 Ricardo Correia
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
# Unlike the rest of hashsync, which is under the GPL, this script is under
# the license that the FSF recommends for small programs, so that it can be
# adapted freely. LICENSE-Apache-2.0 next to it has the full text.

set -euo pipefail

# Copy the closures of store paths from one host to another with
# nix-copy-closure, carrying path signatures while deduplicating the transfer
# through hashsync. The source sends only the paths that the destination does
# not have, and hashsync sends only the blocks that the destination does not
# have in its Nix store.
#
# Without --from, this host pushes the paths to the destination with
# hashsync; without --to, it pulls them from the source. With both, the
# destination pulls the paths, and logs in to the source with the SSH agent
# that this host forwards to it. That login has no terminal to prompt on, so
# the source must accept a key in the agent, and the destination must already
# know the host key of the source.
#
# Both hosts need Nix and hashsync, and commands run over SSH must find
# nix-store and hashsync in the PATH (and nix-copy-closure on the destination
# when both --from and --to are given). Signed paths whose keys are trusted by
# the destination's Nix daemon can be copied by any user allowed to talk to
# it; unsigned paths still require a trusted user (root, or a user in
# trusted-users in nix.conf), as with nix-copy-closure.
#
# This script uses a separate hashsync profile named nix, whose roots on the
# destination should include /nix/store. The source needs no profile. For
# example, in ~/.config/hashsync/nix.toml:
#
#     [[roots]]
#     path = "/nix/store/*"
#     immutable = true
#     exclude = [".links"]
#     may_vanish = true
#
# Build the index once with "hashsync update --profile nix": otherwise the
# first copy builds it, and deduplicates little until it is done. Each copy
# then keeps the index up to date.

usage() {
	echo "usage: ${0##*/} [--from [USER@]HOST] [--to [USER@]HOST] PATH..." >&2
	echo "The default of --from and --to is this host. Give one of them or both." >&2
	exit 2
}

# Copy the closures of PATHS with nix-copy-closure, routing its SSH transport
# through hashsync ssh. MODE is --from (pull, deduplicating against this host's
# nix profile) or --to (push, deduplicating against HOST's nix profile).
#
# nix-copy-closure speaks Nix's legacy SSH serve protocol (nix-store --serve
# --write), which carries path signatures and streams unframed NARs in both
# directions without requiring experimental Nix features. By contrast,
# nix-store --export drops signatures, and ssh-ng:// (nix-daemon --stdio)
# pushes NARs through Nix's FramedSink (32 KiB buffer fed in 8 KiB reads),
# inserting 8-byte frame headers every 24 KiB and 8 KiB and breaking roughly
# half of hashsync's 16 KiB block matches.
#
# Nix's SSHMaster hardcodes `ssh` on PATH, probes for a ControlMaster with
# `ssh -O check`, waits for a LocalCommand "started" line on stdout when no
# master is running, and SIGKILLs its ssh child when tearing down a
# connection. The temporary ssh shim below:
# - answers `-O` with exit status 0 so Nix skips ControlMaster setup and the
#   "started" handshake;
# - strips Nix's ssh flags (keeping any `-p` port) and passes `-S none` to the
#   real ssh so hashsync's data and control sessions do not share a
#   ControlMaster connection;
# - runs hashsync ssh in a child subshell so Nix's SIGKILL kills only the
#   shim; hashsync ssh then sees stdin EOF, runs its post-transfer index
#   update, prints its summary, and reports its exit status over a FIFO.
copy_closure() {
	local mode="$1"
	local host="$2"
	shift 2

	if [[ "$mode" == "--from" ]] && nix-store --check-validity -- "$@" 2>/dev/null; then
		return
	fi

	local orig_path="$PATH"
	local work
	work="$(mktemp -d)"

	# Clean up the temporary directory, and stop nix-copy-closure and any
	# background hashsync ssh if interrupted. Embed the expanded path so traps
	# do not depend on local variables staying in scope.
	local cleanup_cmd
	cleanup_cmd="for _f in ${work@Q}/nix.pid ${work@Q}/pids; do
		if [[ -f \$_f ]]; then
			while IFS= read -r _p; do
				[[ -n \$_p ]] && kill \"\$_p\" 2>/dev/null || true
			done <\"\$_f\"
		fi
	done
	rm -rf -- ${work@Q}"
	trap "$cleanup_cmd" EXIT
	trap "$cleanup_cmd; trap - EXIT INT; kill -INT \$\$" INT
	trap "$cleanup_cmd; trap - EXIT TERM; kill -TERM \$\$" TERM

	mkfifo "$work/done"
	{
		printf '#!%s\n' "$BASH"
		cat <<'SHIM'
set -euo pipefail

orig_path="$_HASHSYNC_ORIG_PATH"
work="$_HASHSYNC_DIR"
mode="$_HASHSYNC_MODE"

# Answer Nix's `ssh -O check ...` master probe so Nix skips ControlMaster
# setup and does not wait for a LocalCommand "started" line on stdout.
for arg in "$@"; do
	case "$arg" in
	--) break ;;
	-O|-O*) exit 0 ;;
	esac
done

host=
ssh_cmd='ssh -S none'
while [[ $# -gt 0 ]]; do
	case "$1" in
	--)
		shift
		break
		;;
	-p)
		if [[ $# -ge 2 && "$2" =~ ^[0-9]+$ ]]; then
			ssh_cmd+=" -p $2"
		fi
		shift 2 || break
		;;
	-p[0-9]*)
		if [[ "$1" =~ ^-p[0-9]+$ ]]; then
			ssh_cmd+=" $1"
		fi
		shift
		;;
	# Skip other OpenSSH options that take a separate argument.
	-[BbcDEeFIiJLlmOoPQRSwW])
		shift 2 || break
		;;
	-*)
		shift
		;;
	*)
		if [[ -z "$host" ]]; then
			host="$1"
		fi
		shift
		;;
	esac
done

if [[ -z "$host" || $# -eq 0 ]]; then
	echo "hashsync-copy-closure: unexpected ssh arguments" >&2
	exit 1
fi

if [[ "$mode" == "--from" ]]; then
	hs_args=(--profile nix)
else
	hs_args=(--server-profile nix --dedup-stdin)
fi
# The Nix serve protocol is request-response, so do not use --batch-stdin or
# --batch-stdout.
hs_args+=(--no-shell --ssh "$ssh_cmd")

# Run hashsync ssh in a child subshell so Nix's SIGKILL on connection teardown
# hits only this shim. Both the shim and the subshell close fd 0 and fd 1
# immediately after spawning hashsync ssh so Nix sees EOF on stdout as soon as
# hashsync ssh exits (avoiding deadlock on early failures).
printf '1\n' >>"$work/launched"
(
	status=0
	env -u _HASHSYNC_ORIG_PATH -u _HASHSYNC_DIR -u _HASHSYNC_MODE \
		PATH="$orig_path" \
		hashsync ssh "${hs_args[@]}" -- "$host" "$@" <&0 &
	hs_pid=$!
	exec <&- >&-
	printf '%s\n' "$hs_pid" >>"$work/pids"
	wait "$hs_pid" || status=$?
	if [[ -p "$work/done" ]]; then
		printf '%s\n' "$status" >"$work/done" 2>/dev/null || true
	fi
) <&0 &
sub_pid=$!
exec <&- >&-
wait "$sub_pid"
SHIM
	} >"$work/ssh"
	chmod +x "$work/ssh"

	local status=0
	local nix_pid
	# Redirect stdin from /dev/null so nothing reads stdin (on a remote
	# destination, stdin carries the script sent over `ssh -A ... bash -s`).
	# Unset NIX_SSHOPTS so ambient SSH options (e.g. -C or ControlMaster) do
	# not interfere with hashsync. Run in the background and wait so trapped
	# INT/TERM signals interrupt immediately rather than waiting for
	# nix-copy-closure to exit.
	PATH="$work:$orig_path" \
		_HASHSYNC_ORIG_PATH="$orig_path" \
		_HASHSYNC_DIR="$work" \
		_HASHSYNC_MODE="$mode" \
		env -u NIX_SSHOPTS \
		nix-copy-closure "$mode" -- "$host" "$@" </dev/null &
	nix_pid=$!
	printf '%s\n' "$nix_pid" >"$work/nix.pid"
	wait "$nix_pid" || status=$?
	rm -f -- "$work/nix.pid"

	# Wait for every launched hashsync ssh to finish its clean shutdown (index
	# update and summary) after Nix closes the pipe.
	if [[ -f "$work/launched" ]]; then
		local hs_status
		while IFS= read -r _; do
			hs_status=0
			read -r hs_status <"$work/done" || true
			if [[ $status -eq 0 && $hs_status -ne 0 ]]; then
				status=$hs_status
			fi
		done <"$work/launched"
	fi
	rm -f -- "$work/pids"

	rm -rf -- "$work"
	trap - EXIT INT TERM
	return "$status"
}

from=
to=
while [[ $# -gt 0 ]]; do
	case "$1" in
	--from)
		[[ $# -ge 2 ]] || usage
		from="$2"
		shift 2
		;;
	--to)
		[[ $# -ge 2 ]] || usage
		to="$2"
		shift 2
		;;
	--)
		shift
		break
		;;
	-*)
		usage
		;;
	*)
		break
		;;
	esac
done

if [[ $# -eq 0 || ( -z "$from" && -z "$to" ) ]]; then
	usage
fi

if [[ -z "$to" ]]; then
	copy_closure --from "$from" "$@"
elif [[ -z "$from" ]]; then
	copy_closure --to "$to" "$@"
else
	# The destination pulls the paths. Its login shell (e.g. fish) only
	# starts bash, which reads the function and the call from stdin.
	ssh -A "$to" bash -s <<-EOF
		set -euo pipefail
		$(declare -f copy_closure)
		copy_closure --from ${from@Q} ${*@Q}
	EOF
fi
