package gmq

import (
	"context"
	"time"

	"github.com/dlclark/regexp2"
)

// The event handler for queues.
type QueueEventHandler interface {
	// Triggered by `Status`.
	OnStatus(queue GmqQueue, status Status)

	// Triggered when there are errors.
	OnError(queue GmqQueue, err error)
}

// The message handler for queues.
type QueueMessageHandler interface {
	// Triggered for new incoming `Message`s.
	OnMessage(queue GmqQueue, message Message)
}

// The operations for queues.
type GmqQueue interface {
	// To get the queue name.
	Name() string

	// Is the queue a receiver.
	IsRecv() bool

	// To get the connection status.
	Status() Status

	// To subscribe the queue status. The channel receives the current status first and then the
	// latest status when it changes. Intermediate statuses may be skipped if the subscriber is
	// slow. Call the returned function to unsubscribe.
	SubscribeStatus() (<-chan Status, func())

	// To subscribe the queue errors. Errors are dropped if the channel is full. Call the returned
	// function to unsubscribe.
	SubscribeErrors() (<-chan error, func())

	// To set the queue event handler. Use `nil` to remove the handler.
	SetHandler(handler QueueEventHandler)

	// To set the queue message handler.
	SetMsgHandler(handler QueueMessageHandler) error

	// To connect to the message queue. The `GmqQueue` will connect to the queue using a go-routine
	// report status with `Status`.
	//
	// `Note` You MUST call `SetMsgHandler()` before `Connect()`.
	Connect() error

	// To connect and wait for `Connected`, the first error, the timeout or the context. The queue
	// keeps reconnecting after errors like `Connect()`.
	//
	// Returns `ConnectTimeout` after the timeout and `ctx.Err()` when the context is done. Use zero
	// `timeout` to wait for the context only.
	ConnectAsync(ctx context.Context, timeout time.Duration) error

	// To close the connection.
	Close() error

	// To check if the message can be sent without exceeding the size limit. This can be used
	// before spawning a go-routine to send the message.
	CheckMsgSize(payloadLen int, props MsgProps) error

	// To send a message with the properties (for senders only).
	//
	// Reliable queues wait for the AMQP publisher confirm or the MQTT PUBACK until the confirm
	// timeout of the queue options or the context is done.
	SendMsg(ctx context.Context, payload []byte, props MsgProps) error
}

// The operations for incoming messages.
type Message interface {
	// To get the payload.
	Payload() []byte

	// To get the content type of the payload. Empty if the sender does not set it.
	ContentType() string

	// To get the headers that the sender sets.
	Headers() []MsgHeader

	// Use this if the message is processed successfully.
	Ack() error

	// To requeue the message and the broker will send the message in the future.
	//
	// `Note`: only AMQP or protocols that support requeuing are effective. MQTT acknowledges and
	// drops the message.
	Nack() error
}

// The properties of a message to send.
type MsgProps struct {
	// The content type of the payload. Empty for no content type.
	ContentType string
	// The headers. AMQP sends them as message headers and MQTT sends them as user properties.
	Headers []MsgHeader
}

// A message header.
type MsgHeader struct {
	Name  string
	Value string
}

const (
	// The accepted pattern of the queue name.
	QueueNamePattern = "^[a-z0-9_-]+([\\.]{1}[a-z0-9_-]+)*$"
)

// Pre-compiled regex for queue name validation.
var queueNameRegex = regexp2MustCompile(QueueNamePattern)

// To validate the queue name.
func nameValidate(name string) bool {
	match, _ := queueNameRegex.MatchString(name)
	return match
}

// Compile a regexp2 pattern, panics on failure.
func regexp2MustCompile(pattern string) *regexp2.Regexp {
	re, err := regexp2.Compile(pattern, regexp2.None)
	if err != nil {
		panic("invalid regex pattern: " + pattern)
	}
	return re
}
