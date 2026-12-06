package gmq

import (
	"context"
	"crypto/tls"
	"errors"
	"maps"
	"net"
	"os"
	"sync"
	"time"

	randomString "github.com/delphinus/random-string"
	amqp "github.com/rabbitmq/amqp091-go"
)

// Manages an AMQP connection.
type AmqpConnection struct {
	// Options of the connection.
	opts amqpInnerOptions
	// Connection status.
	status *statusCell
	// The connection errors.
	errors *errorBroadcaster
	// Mutex for `conn` and `stop`.
	mutex sync.Mutex
	// Hold the connection instance.
	conn *amqp.Connection
	// Closed to stop the event loop. `nil` if the event loop is not running.
	stop chan struct{}
	// Event handlers.
	handlers map[string]ConnectionHandler
	// Handler mutex.
	handlersMutex sync.RWMutex
}

// The connection options.
type AmqpConnectionOptions struct {
	// Connection URI. Use `amqp|amqps://username:password@host:port/vhost` format.
	//
	// Default is `amqp://localhost/%2f`.
	URI string
	// Connection timeout in milliseconds.
	//
	// Default or zero value is `3000`.
	ConnectTimeoutMS uint64
	// Time in milliseconds from disconnection to reconnection.
	//
	// Default or zero value is `1000`.
	ReconnectMS uint64
	// TLS configuration for `amqps`. Use `nil` for the default configuration.
	TLSConfig *tls.Config
}

// The validated options for management.
type amqpInnerOptions struct {
	// The connection URI.
	uri string
	// Connection timeout.
	connectTimeout time.Duration
	// Time from disconnection to reconnection.
	reconnect time.Duration
	// TLS configuration.
	tlsConfig *tls.Config
}

// Default values.
const (
	// Default connect timeout in milliseconds.
	defConnTimeoutMS = 3000
	// Default reconnect time in milliseconds.
	defReconnTimeMS = 1000
)

var _ GmqConnection = (*AmqpConnection)(nil)

// Create a AMQP connection instance.
func NewAmqpConnection(opts AmqpConnectionOptions) (*AmqpConnection, error) {
	if opts.URI == "" {
		opts.URI = "amqp://localhost"
	}
	if _, err := parseURL(opts.URI); err != nil {
		return nil, err
	}
	if _, err := amqp.ParseURI(opts.URI); err != nil {
		return nil, err
	}
	if opts.ConnectTimeoutMS == 0 {
		opts.ConnectTimeoutMS = defConnTimeoutMS
	}
	if opts.ReconnectMS == 0 {
		opts.ReconnectMS = defReconnTimeMS
	}

	return &AmqpConnection{
		opts: amqpInnerOptions{
			uri:            opts.URI,
			connectTimeout: time.Duration(opts.ConnectTimeoutMS) * time.Millisecond,
			reconnect:      time.Duration(opts.ReconnectMS) * time.Millisecond,
			tlsConfig:      opts.TLSConfig,
		},
		status:   newStatusCell(Closed),
		errors:   newErrorBroadcaster(),
		handlers: map[string]ConnectionHandler{},
	}, nil
}

func (c *AmqpConnection) Status() Status {
	return c.status.get()
}

func (c *AmqpConnection) SubscribeStatus() (<-chan Status, func()) {
	return c.status.subscribe()
}

func (c *AmqpConnection) SubscribeErrors() (<-chan error, func()) {
	return c.errors.subscribe()
}

func (c *AmqpConnection) AddHandler(handler ConnectionHandler) string {
	id := randomString.Generate(idSize)
	c.handlersMutex.Lock()
	c.handlers[id] = handler
	c.handlersMutex.Unlock()
	return id
}

func (c *AmqpConnection) RemoveHandler(id string) {
	c.handlersMutex.Lock()
	delete(c.handlers, id)
	c.handlersMutex.Unlock()
}

func (c *AmqpConnection) Connect() error {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	if c.stop != nil {
		return nil
	}
	c.stop = make(chan struct{})
	c.status.set(Connecting)
	go c.eventLoop(c.stop)
	return nil
}

func (c *AmqpConnection) ConnectAsync(ctx context.Context, timeout time.Duration) error {
	return connectAndWait(ctx, timeout, c.status, c.errors, c.Connect)
}

func (c *AmqpConnection) Close() error {
	c.mutex.Lock()
	if c.stop == nil {
		c.mutex.Unlock()
		return nil
	}
	close(c.stop)
	c.stop = nil
	c.status.set(Closing)
	conn := c.conn
	c.conn = nil
	c.mutex.Unlock()

	var err error
	if conn != nil {
		if err = conn.Close(); errors.Is(err, amqp.ErrClosed) {
			err = nil
		}
	}

	c.status.set(Closed)
	c.notifyStatus(Closed)
	return err
}

// To get the raw AMQP connection instance for channel declaration.
func (c *AmqpConnection) getRawConnection() *amqp.Connection {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	return c.conn
}

// To notify the status to all handlers.
func (c *AmqpConnection) notifyStatus(status Status) {
	c.handlersMutex.RLock()
	handlers := maps.Clone(c.handlers)
	c.handlersMutex.RUnlock()

	for id, handler := range handlers {
		go handler.OnStatus(id, c, status)
	}
}

// The event loop to manage and monitor the connection instance.
func (c *AmqpConnection) eventLoop(stop <-chan struct{}) {
	for {
		select {
		case <-stop:
			return
		default:
		}

		conn, err := c.dial()
		if err != nil {
			if notClosing(c.status.get()) {
				c.errors.send(err)
			}
			if !sleepOrStop(c.opts.reconnect, stop) {
				return
			}
			continue
		}

		// Keep the connection before notifying the status for queues to open channels.
		c.mutex.Lock()
		select {
		case <-stop:
			c.mutex.Unlock()
			_ = conn.Close()
			return
		default:
		}
		c.conn = conn
		closed := conn.NotifyClose(make(chan *amqp.Error, 1))
		c.mutex.Unlock()
		if !c.status.setIf(Connected, notClosing) {
			return
		}
		c.notifyStatus(Connected)

		select {
		case <-stop:
			return
		case <-closed:
		}

		if !c.status.setIf(Disconnected, notClosing) {
			return
		}
		c.mutex.Lock()
		if c.conn == conn {
			c.conn = nil
		}
		c.mutex.Unlock()
		_ = conn.Close()
		c.notifyStatus(Disconnected)

		if !sleepOrStop(c.opts.reconnect, stop) {
			return
		}
		if !c.status.setIf(Connecting, notClosing) {
			return
		}
		c.notifyStatus(Connecting)
	}
}

// To dial the connection.
func (c *AmqpConnection) dial() (*amqp.Connection, error) {
	config := amqp.Config{
		Dial: amqp.DefaultDial(c.opts.connectTimeout),
	}
	if c.opts.tlsConfig != nil {
		// amqp091-go sets `ServerName` of the configuration, so do not change the user's one.
		config.TLSClientConfig = c.opts.tlsConfig.Clone()
	}
	start := time.Now()
	conn, err := amqp.DialConfig(c.opts.uri, config)
	if err != nil {
		// amqp091-go wraps the handshake timeout as `*amqp.Error` without the original error, so
		// also check the elapsed time.
		var netErr net.Error
		if errors.Is(err, os.ErrDeadlineExceeded) || (errors.As(err, &netErr) && netErr.Timeout()) ||
			time.Since(start) >= c.opts.connectTimeout {
			return nil, ConnectTimeout
		}
		return nil, err
	}
	return conn, nil
}
