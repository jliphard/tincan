#!/bin/sh
# Regenerates tincanpb/tincan.pb.go from tincan.proto.
#
# Needs protoc (https://grpc.io/docs/protoc-installation/, or
# `brew install protobuf`) and the Go plugin:
#
#   go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.6
set -e
cd "$(dirname "$0")"
protoc --go_out=. --go_opt=module=github.com/jliphard/tincan tincan.proto
gofmt -l tincanpb
