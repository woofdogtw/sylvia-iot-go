# general-mq

[![Documentation](https://pkg.go.dev/badge/github.com/woofdogtw/sylvia-iot-go/general-mq.svg)](https://pkg.go.dev/github.com/woofdogtw/sylvia-iot-go/general-mq)
![CI](https://github.com/woofdogtw/sylvia-iot-go/actions/workflows/build-test.yaml/badge.svg)
[![Coverage](https://raw.githubusercontent.com/woofdogtw/sylvia-iot-go/gh-pages/docs/coverage/general-mq/badge.svg)](https://woofdogtw.github.io/sylvia-iot-go/coverage/general-mq/)
[![License](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

> This is the Go implementation (the original project is [**here**](https://github.com/woofdogtw/sylvia-iot-core/tree/main/general-mq)).

General purposed interfaces for message queues. Now we provide the following implementations:

- AMQP 0-9-1
- MQTT 5 (the broker MUST support MQTT 5)

By using these classes, you can configure queues with the following properties:

- Unicast or broadcast.
- Reliable or best-effort.

**Notes**

- MQTT uses **shared queues** to implement unicast.
- AMQP uses **confirm channels** to implement reliable publish, and MQTT uses **QoS 1** to
  implement reliable publish/subscribe.
- The reliable `SendMsg()` waits for the AMQP publisher confirm or the MQTT PUBACK. Unicast
  messages that cannot be routed to a receiver return `Unroutable`.
- Receivers **MUST** call `Ack()` or `Nack()` for every message. The broker stops sending
  messages after reaching the AMQP `Prefetch` or the MQTT `ReceiveMaximum` of unacknowledged
  messages.
- Errors are `GmqError` values. Use `errors.Is()` to check them.
- Use `ConnectAsync()` to wait for the connected status, or `SubscribeStatus()` and
  `SubscribeErrors()` to watch status changes and errors.

# Relationships of Connections and Queues

The term **connection** describes a TCP/TLS connection to the message broker.
The term **queue** describes a message queue or a topic within a connection.
You can use one connection to manage multiple queues, or one connection to manage one queue.

A queue can only be a receiver or a sender at a time.

### Connections for sender/receiver queues with the same name

The sender and the receiver are usually different programs, there are two connections to hold two
queues.

For the special case that a program acts both the sender and the receiver using the same queue:

- The AMQP implementation uses one **Channel** for one queue, so the program can manages all
  queues with one connection.
- The MQTT implementation **MUST** uses one connection for one queue, or both sender and receiver
  will receive packets.

# Test

Please prepare a [RabbitMQ](https://www.rabbitmq.com/) broker and a [EMQX](https://emqx.io/)
broker at **localhost** with the management APIs and the TLS listeners using the test certificate
for testing.

- To install using Docker in the root directory of this repository:

      $ docker run --rm --name rabbitmq -d \
          -p 5671:5671 -p 5672:5672 -p 15672:15672 \
          -v "$(pwd)/.github/workflows/files/certs":/conf/certs:ro \
          -v "$(pwd)/.github/workflows/files/rabbitmq-tls.conf":/etc/rabbitmq/conf.d/20-tls.conf:ro \
          rabbitmq:management-alpine
      $ docker run --rm --name emqx -d \
          -p 1883:1883 -p 8883:8883 -p 18083:18083 \
          -e EMQX_LISTENERS__SSL__DEFAULT__SSL_OPTIONS__CERTFILE=/conf/certs/server.crt \
          -e EMQX_LISTENERS__SSL__DEFAULT__SSL_OPTIONS__KEYFILE=/conf/certs/server.key \
          -v "$(pwd)/.github/workflows/files/certs":/conf/certs:ro \
          emqx/emqx

Then run the test:

    $ go test -tags= -v ./tests

# Example

Launch RabbitMQ and then run AMQP example:

    $ go run examples/simple.go

Launch EMQX and then run MQTT example:

    $ RUN_MQTT= go run examples/simple.go
