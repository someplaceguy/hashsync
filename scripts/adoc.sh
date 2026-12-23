#!/usr/bin/env bash
#
# Copyright 2026 Ricardo Correia
# SPDX-License-Identifier: GPL-3.0-or-later
#
# Regenerate docs/hashsync.adoc, the AsciiDoc rendering of the man page,
# with pandoc, from `docs/hashsync.1`:
#
#     scripts/adoc.sh
#
# Run it after changing the man page, and commit the regenerated
# docs/hashsync.adoc with the change. `scripts/release.sh` also runs it, and
# stops if that changes the file.

set -euo pipefail

cd "$(dirname "$0")/.."

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

# pandoc's line wrapping would split long terms of description lists, which
# AsciiDoc needs on one line.
./shell.sh pandoc \
	--from=mdoc --to=asciidoc --standalone --wrap=none \
	--log="$tmp/pandoc.log" -o "$tmp/raw.adoc" docs/hashsync.1

# pandoc leaves out a line whose macro it doesn't support, and only logs that
# at level INFO, which --fail-if-warnings ignores. So the script fails on any
# message in the log, which is a JSON array.
log=$(cat "$tmp/pandoc.log")
if [ "$log" != "[]" ]; then
	echo "$log" >&2
	echo "adoc: pandoc skipped a macro or warned; see its log above" >&2
	exit 1
fi

# pandoc indents the blocks of a description list item by two spaces per
# level, together with the `+` lines that join them, but AsciiDoc does not
# nest by indentation: asciidoctor only takes a `+` at the start of a line,
# reads an indented block after one as literal text, and attaches the block
# to the innermost item unless empty lines before the `+` move it up, one
# per level. So this unindents each indented `+` and the line after it, and
# adds an empty line for each level that the `+` is less indented than the
# text before it.
awk '
BEGIN {
	print "// Generated from hashsync.1 by scripts/adoc.sh; edit hashsync.1 instead."
}
{
	match($0, /^ */)
	indent = RLENGTH
	text = substr($0, indent + 1)
	if (text == "+" && indent > 0) {
		for (n = last_indent - indent; n >= 2; n -= 2)
			print ""
		print "+"
		after_plus = 1
		next
	}
	print (after_plus ? text : $0)
	after_plus = 0
	if (text != "")
		last_indent = indent
}
' "$tmp/raw.adoc" >"$tmp/hashsync.adoc"

mv "$tmp/hashsync.adoc" docs/hashsync.adoc
