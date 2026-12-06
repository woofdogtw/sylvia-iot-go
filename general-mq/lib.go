package gmq

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"sync"
	"time"
)

// Error type of general-mq. It implements `error`, so use `errors.Is()` to check errors.
type GmqError int

// Status of connections and queues.
type Status int

// The status that notifies the subscribers when it changes.
type statusCell struct {
	mutex  sync.Mutex
	status Status
	subs   map[uint64]chan Status
	nextID uint64
}

// The errors that are sent to the subscribers.
type errorBroadcaster struct {
	mutex  sync.Mutex
	subs   map[uint64]chan error
	nextID uint64
}

// general-mq error. The values are sorted by names except MQTT only errors at the end.
const (
	// The confirm of a reliable queue is not received in time. The message may have been
	// delivered.
	ConfirmTimeout GmqError = iota
	// The connection or the queue is not connected in time.
	ConnectTimeout
	// The connection or the channel is closed before receiving the confirm of a reliable queue.
	// The message may have been delivered.
	ConnectionLost
	// The broker rejected the message of a reliable queue.
	Nacked
	// The queue does not have a message handler.
	NoMsgHandler
	// The connection is not connected or the queue (topic) is not connected (declared/subscribed).
	NotConnected
	// The queue is a receiver that cannot send messages.
	QueueIsReceiver
	// No receiver can receive the message of a reliable unicast queue.
	Unroutable
	// The message exceeds the maximum packet size of the connection (MQTT only).
	PacketTooLarge
)

// Status definitions for connections and queues.
const (
	// The connection/queue is closing.
	Closing Status = iota
	// The connection/queue is closed by the program.
	Closed
	// Connecting to the message broker or the queue.
	Connecting
	// Connected to the message broker or queue.
	Connected
	// The connection/queue is not connected. It will retry connecting to the broker or queue
	// automatically.
	Disconnected
)

// Common constants.
const (
	// Identifier length of inner handlers.
	idSize = 24
	// Capacity of the error channel of each subscriber.
	errorCapacity = 16
)

func (e GmqError) Error() string {
	return e.String()
}

func (e GmqError) String() string {
	switch e {
	case ConfirmTimeout:
		return "confirm timeout"
	case ConnectTimeout:
		return "connect timeout"
	case ConnectionLost:
		return "connection lost"
	case Nacked:
		return "message nacked"
	case NoMsgHandler:
		return "no message handler"
	case NotConnected:
		return "not connected"
	case QueueIsReceiver:
		return "this queue is a receiver"
	case Unroutable:
		return "message unroutable"
	case PacketTooLarge:
		return "packet too large"
	}
	return "unknown error"
}

func (s Status) String() string {
	switch s {
	case Closing:
		return "closing"
	case Closed:
		return "closed"
	case Connecting:
		return "connecting"
	case Connected:
		return "connected"
	case Disconnected:
		return "disconnected"
	}
	return "unknown"
}

// To create a status cell.
func newStatusCell(status Status) *statusCell {
	return &statusCell{
		status: status,
		subs:   map[uint64]chan Status{},
	}
}

// To get the status.
func (s *statusCell) get() Status {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return s.status
}

// To set the status. Returns `true` if the status is changed.
func (s *statusCell) set(status Status) bool {
	return s.setIf(status, func(Status) bool { return true })
}

// To set the status if `cond` returns `true` for the current status. Returns the result of `cond`.
func (s *statusCell) setIf(status Status, cond func(current Status) bool) bool {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if !cond(s.status) {
		return false
	}
	if s.status != status {
		s.status = status
		for _, ch := range s.subs {
			notifyLatest(ch, status)
		}
	}
	return true
}

// To subscribe the status. The channel receives the current status first and then the latest
// status when it changes. Intermediate statuses may be skipped if the subscriber is slow. Call the
// returned function to unsubscribe and close the channel.
func (s *statusCell) subscribe() (<-chan Status, func()) {
	ch := make(chan Status, 1)
	s.mutex.Lock()
	id := s.nextID
	s.nextID++
	s.subs[id] = ch
	ch <- s.status
	s.mutex.Unlock()

	var once sync.Once
	return ch, func() {
		once.Do(func() {
			s.mutex.Lock()
			delete(s.subs, id)
			close(ch)
			s.mutex.Unlock()
		})
	}
}

// To create an error broadcaster.
func newErrorBroadcaster() *errorBroadcaster {
	return &errorBroadcaster{subs: map[uint64]chan error{}}
}

// To send the error to all subscribers. Errors are dropped for subscribers whose channels are full.
func (b *errorBroadcaster) send(err error) {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	for _, ch := range b.subs {
		select {
		case ch <- err:
		default:
		}
	}
}

// To subscribe errors. Call the returned function to unsubscribe and close the channel.
func (b *errorBroadcaster) subscribe() (<-chan error, func()) {
	ch := make(chan error, errorCapacity)
	b.mutex.Lock()
	id := b.nextID
	b.nextID++
	b.subs[id] = ch
	b.mutex.Unlock()

	var once sync.Once
	return ch, func() {
		once.Do(func() {
			b.mutex.Lock()
			delete(b.subs, id)
			close(ch)
			b.mutex.Unlock()
		})
	}
}

// To replace the pending value of the channel with the latest value.
func notifyLatest(ch chan Status, status Status) {
	select {
	case <-ch:
	default:
	}
	ch <- status
}

// To wait for the connected status, the first error, the timeout or the context.
//
// Returns `ConnectTimeout` for the timeout and `ctx.Err()` for the context.
func waitConnected(ctx context.Context, timeout time.Duration, status <-chan Status,
	errs <-chan error) error {
	var timer <-chan time.Time
	if timeout > 0 {
		t := time.NewTimer(timeout)
		defer t.Stop()
		timer = t.C
	}

	for {
		select {
		case s, ok := <-status:
			if !ok {
				return NotConnected
			} else if s == Connected {
				return nil
			}
		case err, ok := <-errs:
			if !ok {
				errs = nil
				continue
			}
			return err
		case <-timer:
			return ConnectTimeout
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// To connect with `connect` and wait for the connected status, the first error, the timeout or the
// context.
func connectAndWait(ctx context.Context, timeout time.Duration, status *statusCell,
	errs *errorBroadcaster, connect func() error) error {
	statusCh, unsubStatus := status.subscribe()
	defer unsubStatus()
	errCh, unsubErrs := errs.subscribe()
	defer unsubErrs()
	if err := connect(); err != nil {
		return err
	}
	return waitConnected(ctx, timeout, statusCh, errCh)
}

// To sleep for the duration or until the stop channel is closed. Returns `false` if stopped.
func sleepOrStop(d time.Duration, stop <-chan struct{}) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-stop:
		return false
	}
}

// To wait until the status satisfies `cond` or the stop channel is closed. Returns `false` if
// stopped.
func waitStatus(status *statusCell, stop <-chan struct{}, cond func(Status) bool) bool {
	ch, unsub := status.subscribe()
	defer unsub()
	for {
		select {
		case s := <-ch:
			if cond(s) {
				return true
			}
		case <-stop:
			return false
		}
	}
}

// To check if the status is not closing or closed.
func notClosing(s Status) bool {
	return s != Closing && s != Closed
}

// To parse the URL. The error does not contain the URL to avoid exposing the password.
func parseURL(rawURL string) (*url.URL, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		var urlErr *url.Error
		if errors.As(err, &urlErr) {
			return nil, fmt.Errorf("invalid URL: %w", urlErr.Err)
		}
		return nil, errors.New("invalid URL")
	} else if u.Opaque != "" {
		return nil, errors.New("invalid URL")
	}
	return u, nil
}
