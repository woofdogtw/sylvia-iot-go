# Sylvia-IoT Go SDK

[![Documentation](https://pkg.go.dev/badge/github.com/woofdogtw/sylvia-iot-go/sdk.svg)](https://pkg.go.dev/github.com/woofdogtw/sylvia-iot-go/sdk)
![CI](https://github.com/woofdogtw/sylvia-iot-go/actions/workflows/build-test.yaml/badge.svg)
[![Coverage](https://raw.githubusercontent.com/woofdogtw/sylvia-iot-go/gh-pages/docs/coverage/sdk/badge.svg)](https://woofdogtw.github.io/sylvia-iot-go/coverage/sdk/)
[![License](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

> This is the Go implementation (the original project is [**here**](https://github.com/woofdogtw/sylvia-iot-core/tree/main/sylvia-iot-sdk)).

SDK for developing networks (adapters) and applications on Sylvia-IoT. The SDK contains:

- `api`: utilities for accessing Sylvia-IoT **coremgr** APIs.
- `constants`: Sylvia-IoT constants.
- `middlewares`: middlewares.
    - `auth`: token authentication.
- `mq`: managers for managing network/application connections/queues by using `general-mq`.
    - `msg`: Protocol Buffers messages of application and network queues.
- `telemetry`: one-call OpenTelemetry setup to export spans with OTLP over HTTP.

This version works with [sylvia-iot-core](https://github.com/woofdogtw/sylvia-iot-core) v0.5.
Managers with the JSON format (the default) also work with sylvia-iot-core v0.4 and earlier.

# Protocol Buffers

The `mq/msg` package is generated from `proto/sylvia-iot-sdk.proto`, which is the same as the
`sylvia-iot-sdk/proto/sylvia-iot-sdk.proto` of sylvia-iot-core. Run `proto/gen.sh` with `protoc`
and `protoc-gen-go` to generate it again.

# Test

Please prepare the brokers of [general-mq](../general-mq#test) and run
[sylvia-iot-core](https://github.com/woofdogtw/sylvia-iot-core) with
`.github/workflows/files/config.json5` and the database of `.github/workflows/files/test.db.sql`
at **localhost** for testing. Then run the test in the root directory of this repository:

    $ go test -tags= -v ./sdk/tests
