package gmq

import (
	"context"
	"time"
)

// The event handler for connections.
type ConnectionHandler interface {
	// Triggered by `Status`.
	OnStatus(handlerID string, conn GmqConnection, status Status)

	// Triggered when there are errors.
	OnError(handlerID string, conn GmqConnection, err error)
}

// The operations for connections.
type GmqConnection interface {
	// To get the connection status.
	Status() Status

	// To subscribe the connection status. The channel receives the current status first and then
	// the latest status when it changes. Intermediate statuses may be skipped if the subscriber is
	// slow. Call the returned function to unsubscribe.
	SubscribeStatus() (<-chan Status, func())

	// To subscribe the connection errors. Errors are dropped if the channel is full. Call the
	// returned function to unsubscribe.
	SubscribeErrors() (<-chan error, func())

	// To add a connection event handler. This will return an identifier for applications to manage
	// handlers.
	AddHandler(handler ConnectionHandler) string

	// To remove a handler with an idenfier from `AddHandler`.
	RemoveHandler(id string)

	// To connect to the message broker. The `GmqConnection` will connect to the broker using
	// a go-routine and report status with `Status`.
	Connect() error

	// To connect and wait for `Connected`, the first error, the timeout or the context. The
	// connection keeps reconnecting after errors like `Connect()`.
	//
	// Returns `ConnectTimeout` after the timeout and `ctx.Err()` when the context is done. Use zero
	// `timeout` to wait for the context only.
	ConnectAsync(ctx context.Context, timeout time.Duration) error

	// To close the connection.
	Close() error
}
