#!/bin/sh
# Everything mainframeconv claims, checked in one command.
#
# It reads EBCDIC data files described by a copybook and writes Parquet, and
# what it claims is that the values on both sides are the same values. That was
# tested and ungated: no workflow, no script, and five files that gofmt would
# have rewritten.
#
#   ci/check.sh
#
# What it does not cover is printed at the end. That list is the point as much
# as the checks are: a gate that quietly covers less than the reader assumes is
# how a guarantee turns back into a habit.
set -eu

root=$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)
cd "$root"

# Every module in the repository, found rather than listed, so a module added
# without being named here is still gated. Vendored trees and leftover
# worktrees are not ours to check.
modules=$(find . -name go.mod \
	-not -path '*/vendor/*' -not -path '*/third_party/*' \
	-not -path '*/node_modules/*' -not -path '*/.claude/*' \
	-exec dirname {} \; | sort)

for m in $modules; do
	echo "== $m"
	(
		cd "$m"
		unformatted=$(gofmt -l . | grep -vE 'vendor/|third_party/' || true)
		if [ -n "$unformatted" ]; then
			echo "gofmt would rewrite:" >&2
			echo "$unformatted" >&2
			exit 1
		fi
		go vet ./...
		# Into a temporary directory when there is anything to write: `go build
		# ./...` puts a binary beside every main package, and some of those
		# binaries are committed, so the gate left the working tree dirty every
		# time it ran. A module with no main package writes nothing and takes
		# the plain form, because -o wants somewhere to put something.
		if go list -f '{{if eq .Name "main"}}x{{end}}' ./... | grep -q x; then
			go build -o "$(mktemp -d)/" ./...
		else
			go build ./...
		fi
		go test ./... -race -count=1 -timeout=600s
	)
done

# The command's backends sit behind build tags (cmd/mainframeconv/backend_*.go).
# Each slim build must still compile and vet, and the one with no cloud backend
# must link none of their SDKs.
for tags in nocloud no_s3 no_azure no_hdfs; do
	echo "== cmd/mainframeconv -tags $tags"
	go vet -tags "$tags" ./cmd/mainframeconv
	go build -tags "$tags" -o "$(mktemp -d)/" ./cmd/mainframeconv
done
if go list -tags nocloud -deps ./cmd/mainframeconv | grep -E 'aws-sdk-go|azure-sdk-for-go|colinmarc/hdfs|gokrb5'; then
	echo "-tags nocloud still links a cloud SDK (above)" >&2
	exit 1
fi

cat <<'GAPS'

== passed. what this gate does not cover:

  - Parquet as another reader sees it. The output is read back by this
    library's own reader; that Spark, DuckDB or Arrow agree about a written
    file is not checked here.
  - Large files. The sharding paths are exercised at test sizes, and nothing
    here fails when a real unload is orders of magnitude larger.
GAPS
