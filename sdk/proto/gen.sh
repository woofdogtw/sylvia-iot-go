#!/bin/sh
# Generates `mq/msg/sylvia-iot-sdk.pb.go` from `proto/sylvia-iot-sdk.proto`.
#
# The `.proto` file is the same as `sylvia-iot-sdk/proto/sylvia-iot-sdk.proto` of sylvia-iot-core.
# Copy it from sylvia-iot-core when it changes and then run this script.
#
# Requirements:
# - protoc: https://github.com/protocolbuffers/protobuf/releases
# - protoc-gen-go with the same version as `google.golang.org/protobuf` in `go.mod`:
#
#       go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.12

set -e

cd "$(dirname "$0")/.."

protoc -I proto \
    --go_out=mq/msg \
    --go_opt=paths=source_relative \
    --go_opt=Msylvia-iot-sdk.proto="github.com/woofdogtw/sylvia-iot-go/sdk/mq/msg;msg" \
    sylvia-iot-sdk.proto
