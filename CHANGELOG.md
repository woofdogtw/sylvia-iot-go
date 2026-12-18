# Changelog

## 0.2.1 - 2026-12-18

### Changed

- Update dependencies and fix vulnerabilities.

## 0.2.0 - 2026-12-06

Works with [sylvia-iot-core](https://github.com/woofdogtw/sylvia-iot-core) v0.5. Applications and networks that use the JSON format also work with sylvia-iot-core v0.4 and earlier.

### Added

- **MQTT 5**: MQTT connections use MQTT 5 with [paho.golang](https://github.com/eclipse/paho.golang) instead of MQTT 3.1.1. The broker MUST support MQTT 5.
  - **general-mq**: Add `MaxPacketSize` (default 1 MiB) and `ReceiveMaximum` to `MqttConnectionOptions`, and `CheckMsgSize()` to queues. Sending messages larger than the maximum packet size returns `PacketTooLarge`.
- **Message properties**: Send and receive the content type and headers of messages.
  - **general-mq**: Add `MsgProps` for `SendMsg()`, and `ContentType()` and `Headers()` to `Message`. Headers are AMQP message headers or MQTT 5 user properties.
- **Reliable publishing**: The reliable `SendMsg()` waits for the AMQP publisher confirm or the MQTT PUBACK.
  - **general-mq**: Add `ConfirmTimeoutMS` (default 10 seconds) to queue options. Unicast messages that cannot be routed to a receiver return `Unroutable`, and rejected messages return `Nacked`.
- **Connection status events**: Watch status changes and errors of connections and queues instead of polling them.
  - **general-mq**: Add `SubscribeStatus()`, `SubscribeErrors()` and `ConnectAsync()` to connections and queues. `ConnectAsync()` waits for the connected status, the first error, the timeout or the context.
  - **sdk**: Add `SubscribeStatus()` and `WaitReady()` to `mq.ApplicationMgr` and `mq.NetworkMgr`, and `OnError()` to their event handlers.
- **TLS configurations**: Support self-signed certificates and skipping certificate verification.
  - **general-mq**: Add `TLSConfig` to `AmqpConnectionOptions` and `MqttConnectionOptions`.
  - **sdk**: Add `TLSConfig` to `mq.Options` and `api.ClientOptions`.
- **HTTP client timeouts**: HTTP clients time out after 10 seconds of connecting and 30 seconds of idle between reads.
  - **sdk**: Add `ConnectTimeoutMS`, `ReadTimeoutMS` and `TLSConfig` to `api.ClientOptions`, and `api.NewHTTPClient()` for other HTTP clients. `middlewares.AuthMiddleware()` takes the HTTP client.
- **Protocol Buffers**: Application and network queues support Protocol Buffers messages besides JSON. Receivers detect the format by the content type of each message.
  - **sdk**: Add `Format` to `mq.Options` for messages that managers send to the broker. Add the `mq/msg` package generated from `proto/sylvia-iot-sdk.proto` by `proto/gen.sh`.
- **OpenTelemetry**: Propagate the W3C trace context with HTTP headers and message queue headers, and create consumer spans of received messages. Packages use the OpenTelemetry API only and do nothing without a tracer provider.
  - **sdk**: Add the `telemetry` package to export spans with OTLP over HTTP with one call of `telemetry.Init()`.
- **IPv6**: Support IPv6 addresses of hosts in URIs.

### Changed

- **Breaking changes**:
  - **general-mq**:
    - Errors are `GmqError` values that implement `error`. Use `errors.Is()` to check them.
    - `GmqError` values are sorted by names as Rust, and MQTT only `PacketTooLarge` is the last. Use the constants instead of numbers.
    - `SendMsg()` takes the context and `MsgProps`, and `ConnectAsync()` takes the context and the timeout.
    - Receivers MUST call `Ack()` or `Nack()` for every message.
  - **sdk**:
    - Sending functions of managers take the context for the trace context.
    - Message handlers of managers take the context with the consumer span.
    - `api.Client.Request()`, `api.GetUser()` and `api.UpdateUser()` take the context.
    - `api.Client.Request()` returns `*api.Oauth2Error` for errors of the OAuth2 token API.
    - `mq.Options.Prefetch` is also the MQTT receive maximum. Managers with different prefetch values use different MQTT connections.
- Update dependencies. The minimum Go version is 1.26.0 for general-mq and 1.26.10 for sdk.
- **CI**: Run brokers with the test certificate for TLS tests, and build with the minimum Go version of `go.mod`.

### Fixed

- **general-mq**: Hide passwords of URIs in errors.
- **sdk**:
  - Sending functions of managers return errors for messages that are too large.
  - The authentication middleware aborts requests on errors, and rejects multiple `Authorization` headers.
  - Tests use PKCE to get tokens from sylvia-iot-core v0.5.

## 0.1.13 - 2026-11-13

### Changed

- Update dependencies and fix vulnerabilities.

## 0.1.12 - 2026-10-16

### Changed

- Update dependencies and fix vulnerabilities.

## 0.1.11 - 2026-09-04

### Changed

- Update dependencies and fix vulnerabilities.

## 0.1.10 - 2026-08-07

### Changed

- Update dependencies and fix vulnerabilities.

## 0.1.9 - 2026-06-26

### Changed

- Update dependencies and fix vulnerabilities.

## 0.1.8 - 2026-03-20

### Changed

- Update dependencies.

### Fixed

- Fix for AI code review.
    - **general-mq**: Fix race conditions of handler operations and OnStatus() usages.
    - **general-mq**: Fix implicit channel blocking.
    - **general-mq**: Fix MQTT send error handling.
    - **general-mq**: Fix state transition race after Close().
    - **sdk**: Fix access token handling with locks.
    - **sdk**: Fix race condition of connection counter locking.
    - **sdk**: Fix manager status read without lock.
    - **sdk**: Add type assertion safety checks.

## 0.1.7 - 2025-11-28

### Changed

- Update dependencies and fix vulnerabilities.

## 0.1.6 - 2025-07-02

### Changed

- **general-mq**: Use go-routine to handle `OnStatus`.
- Update dependencies.

## 0.1.5 - 2025-04-18

### Changed

- Update dependencies and fix vulnerabilities.

## 0.1.4 - 2025-03-21

### Changed

- Update dependencies and fix vulnerabilities.

## 0.1.3 - 2024-12-20

### Changed

- Update dependencies and fix vulnerabilities.

## 0.1.2 - 2024-08-30

### Changed

- Update dependencies.

## 0.1.1 - 2024-08-02

### Added

- Add SBOM (SPDX and CycloneDX JSON using `syft`) for Releases. See `sbom.tar.xz` in Releases.

### Changed

- Update dependencies.

### Fixed

- **general-mq**: Fix possible nil pointer access.

## 0.1.0 - 2024-05-17

### Changed

- Update CI tools.
- Update dependencies and fix vulnerabilities.

## 0.0.9 - 2023-12-22

### Fixed

- Update dependencies and fix vulnerabilities.

## 0.0.8 - 2023-11-10

### Fixed

- Update dependencies and fix vulnerabilities.

## 0.0.7 - 2023-08-25

### Fixed

- **sdk**: Fix processing token of the auth middleware.

## 0.0.6 - 2023-08-20

### Changed

- **sdk**: **INCOMPATIBLE** API modifications.
    - Modify the `Data` field from `string` to `[]byte` for convenience.

## 0.0.5 - 2023-08-19

### Changed

- **general-mq/sdk**: **INCOMPATIBLE** API modifications.
    - Separates errors, status, messages into three two handlers and three callback functions.

### Fixed

- **sdk**: Fix the dependent version.

## 0.0.4 - 2023-08-12

### Fixed

- **sdk**: Fix the dependent version.

## 0.0.3 - 2023-08-12

### Changed

- Update dependencies.
- **general-mq/sdk**: Provides `persistent` options for AMQP.

## 0.0.2 - 2023-08-11

### Changed

- Update dependencies.

### Fixed

- **general-mq**: Use **persistent** delivery mode when sending data with reliable queues.

## 0.0.1 - 2023-08-08

### Added

- The first release.
