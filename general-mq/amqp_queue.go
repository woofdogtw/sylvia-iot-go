package gmq

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// Manages an AMQP queue.
type AmqpQueue struct {
	// Options of the queue.
	opts AmqpQueueOptions
	// The associated `AmqpConnection`. Cannot be nil.
	conn *AmqpConnection
	// Queue status.
	status *statusCell
	// The queue errors.
	errors *errorBroadcaster
	// Mutex for `channel`, `confirms` and `stop`.
	mutex sync.Mutex
	// Hold the channel instance.
	channel *amqp.Channel
	// Hold the publisher confirms of the channel for a reliable sender.
	confirms *amqpConfirms
	// Closed to stop the event loop. `nil` if the event loop is not running.
	stop chan struct{}
	// The event handler.
	handler QueueEventHandler
	// Handler mutex.
	handlerMutex sync.RWMutex
	// The message handler.
	msgHandler QueueMessageHandler
	// Message handler mutex.
	msgHandlerMutex sync.RWMutex
}

// The queue options.
type AmqpQueueOptions struct {
	// The queue name that is used to map a AMQP queue (unicast) or an exchange (broadcast).
	//
	// The pattern is `QueueNamePattern`.
	Name string
	// `true` for the receiver and `false` for the sender.
	IsRecv bool
	// Reliable by selecting the confirm channel (for publish). `SendMsg()` waits for the
	// publisher confirm.
	Reliable bool
	// `true` for broadcast and `false` for unicast.
	Broadcast bool
	// Time in milliseconds from disconnection to reconnection.
	//
	// Default or zero value is `1000`.
	ReconnectMS uint64
	// The QoS of the receiver queue.
	//
	// `Note`: this value MUST be a positive value.
	Prefetch uint16
	// Use persistent delivery mode.
	Persistent bool
	// Time in milliseconds to wait for the publisher confirm of a reliable sender.
	//
	// Default or zero value is `10000`.
	ConfirmTimeoutMS uint64
}

// The AMQP `Message` implementation.
type amqpMessage struct {
	// Hold the consumer callback channel to operate ack/nack.
	channel *amqp.Channel
	// Hold the consumer callback deliver to operate ack/nack.
	delivery uint64
	// Hold the consumer callback content.
	content []byte
	// The content type of the message.
	contentType string
	// The headers of the message except the internal sequence header.
	headers []MsgHeader
}

// Publisher confirms of a channel.
type amqpConfirms struct {
	// Lock it while publishing to keep the delivery tag order.
	publishMutex sync.Mutex
	// Mutex for `pending`.
	mutex sync.Mutex
	// The pending confirms by delivery tags. `nil` after the channel is closed.
	pending map[uint64]*amqpPendingConfirm
}

// A pending publisher confirm.
type amqpPendingConfirm struct {
	// To send the confirm result.
	result chan error
	// The message is returned as unroutable.
	returned bool
}

// Default values.
const (
	// Default publisher confirm timeout in milliseconds.
	defConfirmTimeoutMS = 10000
	// The header name of the delivery tag to map returned messages.
	amqpSeqHeader = "gmq-seq"
	// The maximum length of AMQP short strings (header names).
	amqpShortStrMax = 255
)

var _ GmqQueue = (*AmqpQueue)(nil)
var _ Message = (*amqpMessage)(nil)

// Create a queue instance.
func NewAmqpQueue(opts AmqpQueueOptions, conn *AmqpConnection) (*AmqpQueue, error) {
	if conn == nil {
		return nil, errors.New("give nil AmqpConnection")
	} else if opts.Name == "" {
		return nil, errors.New("queue name cannot be empty")
	} else if !nameValidate(opts.Name) {
		return nil, fmt.Errorf("queue name %s is not match %s", opts.Name, QueueNamePattern)
	} else if opts.IsRecv && opts.Prefetch == 0 {
		return nil, errors.New("prefetch cannot be zero for a receiver")
	}
	if opts.ReconnectMS == 0 {
		opts.ReconnectMS = defReconnTimeMS
	}
	if opts.ConfirmTimeoutMS == 0 {
		opts.ConfirmTimeoutMS = defConfirmTimeoutMS
	}

	return &AmqpQueue{
		opts:   opts,
		conn:   conn,
		status: newStatusCell(Closed),
		errors: newErrorBroadcaster(),
	}, nil
}

func (q *AmqpQueue) Name() string {
	return q.opts.Name
}

func (q *AmqpQueue) IsRecv() bool {
	return q.opts.IsRecv
}

func (q *AmqpQueue) Status() Status {
	return q.status.get()
}

func (q *AmqpQueue) SubscribeStatus() (<-chan Status, func()) {
	return q.status.subscribe()
}

func (q *AmqpQueue) SubscribeErrors() (<-chan error, func()) {
	return q.errors.subscribe()
}

func (q *AmqpQueue) SetHandler(handler QueueEventHandler) {
	q.handlerMutex.Lock()
	q.handler = handler
	q.handlerMutex.Unlock()
}

func (q *AmqpQueue) SetMsgHandler(handler QueueMessageHandler) error {
	if handler == nil {
		return errors.New("cannot use nil message handler")
	}
	q.msgHandlerMutex.Lock()
	q.msgHandler = handler
	q.msgHandlerMutex.Unlock()
	return nil
}

func (q *AmqpQueue) Connect() error {
	if q.opts.IsRecv && q.getMsgHandler() == nil {
		return NoMsgHandler
	}

	q.mutex.Lock()
	defer q.mutex.Unlock()
	if q.stop != nil {
		return nil
	}
	q.stop = make(chan struct{})
	q.status.set(Connecting)
	go q.eventLoop(q.stop)
	return nil
}

func (q *AmqpQueue) ConnectAsync(ctx context.Context, timeout time.Duration) error {
	return connectAndWait(ctx, timeout, q.status, q.errors, q.Connect)
}

func (q *AmqpQueue) Close() error {
	q.mutex.Lock()
	if q.stop == nil {
		q.mutex.Unlock()
		return nil
	}
	close(q.stop)
	q.stop = nil
	q.status.set(Closing)
	channel := q.channel
	q.channel = nil
	confirms := q.confirms
	q.confirms = nil
	q.mutex.Unlock()

	if confirms != nil {
		confirms.close()
	}
	var err error
	if channel != nil {
		if err = channel.Close(); errors.Is(err, amqp.ErrClosed) {
			err = nil
		}
	}

	q.status.set(Closed)
	if handler := q.getHandler(); handler != nil {
		go handler.OnStatus(q, Closed)
	}
	return err
}

// AMQP has no message size limit in the client side, so this always returns `nil`.
func (q *AmqpQueue) CheckMsgSize(_ int, _ MsgProps) error {
	return nil
}

func (q *AmqpQueue) SendMsg(ctx context.Context, payload []byte, props MsgProps) error {
	if q.opts.IsRecv {
		return QueueIsReceiver
	}

	q.mutex.Lock()
	channel := q.channel
	confirms := q.confirms
	q.mutex.Unlock()
	if channel == nil || channel.IsClosed() {
		return NotConnected
	}

	msg := amqp.Publishing{Body: payload, ContentType: props.ContentType}
	if q.opts.Persistent {
		msg.DeliveryMode = amqp.Persistent
	}
	// Header names longer than 255 bytes cannot be AMQP short strings and are ignored.
	headers := amqp.Table{}
	for _, h := range props.Headers {
		if len(h.Name) <= amqpShortStrMax {
			headers[h.Name] = h.Value
		}
	}
	if len(headers) > 0 {
		msg.Headers = headers
	}
	// Broadcast messages without subscribers are not errors, so only unicast is mandatory.
	mandatory := q.opts.Reliable && !q.opts.Broadcast
	var exchange, routingKey string
	if q.opts.Broadcast {
		exchange = q.opts.Name
	} else {
		routingKey = q.opts.Name
	}

	if !q.opts.Reliable {
		return channel.PublishWithContext(ctx, exchange, routingKey, false, false, msg)
	} else if confirms == nil {
		return NotConnected
	}

	result, err := confirms.publish(func(tag uint64) error {
		if mandatory {
			if msg.Headers == nil {
				msg.Headers = amqp.Table{}
			}
			msg.Headers[amqpSeqHeader] = strconv.FormatUint(tag, 10)
		}
		return channel.PublishWithContext(ctx, exchange, routingKey, mandatory, false, msg)
	}, channel.GetNextPublishSeqNo)
	if err != nil {
		return err
	}

	timer := time.NewTimer(time.Duration(q.opts.ConfirmTimeoutMS) * time.Millisecond)
	defer timer.Stop()
	select {
	case err := <-result:
		return err
	case <-timer.C:
		return ConfirmTimeout
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Get handler with mutex.
func (q *AmqpQueue) getHandler() QueueEventHandler {
	q.handlerMutex.RLock()
	defer q.handlerMutex.RUnlock()
	return q.handler
}

// Get message handler with mutex.
func (q *AmqpQueue) getMsgHandler() QueueMessageHandler {
	q.msgHandlerMutex.RLock()
	defer q.msgHandlerMutex.RUnlock()
	return q.msgHandler
}

// The error handling.
func (q *AmqpQueue) onError(err error) {
	q.errors.send(err)
	if handler := q.getHandler(); handler != nil {
		go handler.OnError(q, err)
	}
}

// To notify the status to the handler.
func (q *AmqpQueue) notifyStatus(status Status) {
	if handler := q.getHandler(); handler != nil {
		go handler.OnStatus(q, status)
	}
}

// The event loop to manage and monitor the channel instance.
func (q *AmqpQueue) eventLoop(stop <-chan struct{}) {
	reconnect := time.Duration(q.opts.ReconnectMS) * time.Millisecond
	for {
		if !waitStatus(q.conn.status, stop, func(s Status) bool { return s == Connected }) {
			return
		}

		channel, confirms, closed, err := q.openChannel()
		if err != nil {
			if channel != nil {
				_ = channel.Close()
			}
			q.onError(err)
			if !sleepOrStop(reconnect, stop) {
				return
			}
			continue
		}

		q.mutex.Lock()
		select {
		case <-stop:
			q.mutex.Unlock()
			if confirms != nil {
				confirms.close()
			}
			_ = channel.Close()
			return
		default:
		}
		q.channel = channel
		q.confirms = confirms
		q.mutex.Unlock()
		if !q.status.setIf(Connected, notClosing) {
			return
		}
		q.notifyStatus(Connected)

		// Wait for the connection status change or the closing of the channel.
		connStatus, unsubConnStatus := q.conn.status.subscribe()
		stopped := func() bool {
			for {
				select {
				case <-stop:
					return true
				case <-closed:
					return false
				case s := <-connStatus:
					if s != Connected {
						return false
					}
				}
			}
		}()
		unsubConnStatus()
		if stopped {
			return
		}

		if !q.status.setIf(Disconnected, notClosing) {
			return
		}
		q.mutex.Lock()
		if q.channel == channel {
			q.channel = nil
			q.confirms = nil
		}
		q.mutex.Unlock()
		if confirms != nil {
			confirms.close()
		}
		_ = channel.Close()
		q.notifyStatus(Disconnected)

		if !sleepOrStop(reconnect, stop) {
			return
		}
		if !q.status.setIf(Connecting, notClosing) {
			return
		}
		q.notifyStatus(Connecting)
	}
}

// To open and declare the channel. The returned channel is not nil on errors after opening the
// channel for closing.
func (q *AmqpQueue) openChannel() (*amqp.Channel, *amqpConfirms, <-chan *amqp.Error, error) {
	rawConn := q.conn.getRawConnection()
	if rawConn == nil {
		return nil, nil, nil, NotConnected
	}
	channel, err := rawConn.Channel()
	if err != nil {
		return nil, nil, nil, err
	}
	closed := channel.NotifyClose(make(chan *amqp.Error, 1))

	var confirms *amqpConfirms
	if q.opts.Reliable && !q.opts.IsRecv {
		confirms = newAmqpConfirms()
		confirms.listen(channel)
	}
	if q.opts.Reliable {
		if err := channel.Confirm(false); err != nil {
			return channel, nil, nil, err
		}
	}

	name := q.opts.Name
	if q.opts.Broadcast {
		err := channel.ExchangeDeclare(name, amqp.ExchangeFanout, false, false, false, false, nil)
		if err != nil {
			return channel, nil, nil, err
		}
		if q.opts.IsRecv {
			queue, err := channel.QueueDeclare("", false, false, true, false, nil)
			if err != nil {
				return channel, nil, nil, err
			}
			if err := channel.QueueBind(queue.Name, "", name, false, nil); err != nil {
				return channel, nil, nil, err
			}
			if err := q.consume(channel, queue.Name); err != nil {
				return channel, nil, nil, err
			}
		}
	} else {
		if _, err := channel.QueueDeclare(name, true, false, false, false, nil); err != nil {
			return channel, nil, nil, err
		}
		if q.opts.IsRecv {
			if err := q.consume(channel, name); err != nil {
				return channel, nil, nil, err
			}
		}
	}
	return channel, confirms, closed, nil
}

// To set QoS and start consuming messages.
func (q *AmqpQueue) consume(channel *amqp.Channel, queueName string) error {
	if err := channel.Qos(int(q.opts.Prefetch), 0, false); err != nil {
		return err
	}
	deliveries, err := channel.Consume(queueName, "", false, false, false, false, nil)
	if err != nil {
		return err
	}
	go func() {
		for delivery := range deliveries {
			handler := q.getMsgHandler()
			if handler == nil {
				continue
			}
			msg := &amqpMessage{
				channel:     channel,
				delivery:    delivery.DeliveryTag,
				content:     delivery.Body,
				contentType: delivery.ContentType,
				headers:     amqpGetHeaders(delivery.Headers),
			}
			go handler.OnMessage(q, msg)
		}
	}()
	return nil
}

func (m *amqpMessage) Payload() []byte {
	return m.content
}

func (m *amqpMessage) ContentType() string {
	return m.contentType
}

func (m *amqpMessage) Headers() []MsgHeader {
	return m.headers
}

func (m *amqpMessage) Ack() error {
	return m.channel.Ack(m.delivery, false)
}

func (m *amqpMessage) Nack() error {
	return m.channel.Nack(m.delivery, false, true)
}

// To create an empty instance.
func newAmqpConfirms() *amqpConfirms {
	return &amqpConfirms{pending: map[uint64]*amqpPendingConfirm{}}
}

// To listen to publisher confirms and returned messages of the channel.
//
// Both notifications are handled in one go-routine with unbuffered channels. amqp091-go sends them
// in the order of the broker, so the return of a message is handled before its confirm.
func (c *amqpConfirms) listen(channel *amqp.Channel) {
	confirmCh := channel.NotifyPublish(make(chan amqp.Confirmation))
	returnCh := channel.NotifyReturn(make(chan amqp.Return))
	go func() {
		defer c.close()
		for confirmCh != nil || returnCh != nil {
			select {
			case confirm, ok := <-confirmCh:
				if !ok {
					confirmCh = nil
					// The channel is closed, so drop all pending confirms.
					c.close()
					continue
				}
				c.resolve(confirm.DeliveryTag, !confirm.Ack)
			case ret, ok := <-returnCh:
				if !ok {
					returnCh = nil
					continue
				}
				value, ok := ret.Headers[amqpSeqHeader].(string)
				if !ok {
					continue
				}
				if tag, err := strconv.ParseUint(value, 10, 64); err == nil {
					c.setReturned(tag)
				}
			}
		}
	}()
}

// To publish a message with `publish` and the delivery tag from `nextTag`. Returns the channel of
// the confirm result.
func (c *amqpConfirms) publish(publish func(tag uint64) error,
	nextTag func() uint64) (<-chan error, error) {
	c.publishMutex.Lock()
	defer c.publishMutex.Unlock()

	tag := nextTag()
	result := make(chan error, 1)
	c.mutex.Lock()
	if c.pending == nil {
		c.mutex.Unlock()
		return nil, NotConnected
	}
	c.pending[tag] = &amqpPendingConfirm{result: result}
	c.mutex.Unlock()

	if err := publish(tag); err != nil {
		c.mutex.Lock()
		if c.pending != nil {
			delete(c.pending, tag)
		}
		c.mutex.Unlock()
		return nil, err
	}
	return result, nil
}

// To mark a pending confirm as returned.
func (c *amqpConfirms) setReturned(tag uint64) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	if confirm, ok := c.pending[tag]; ok {
		confirm.returned = true
	}
}

// To resolve the pending confirm of the tag.
func (c *amqpConfirms) resolve(tag uint64, nacked bool) {
	c.mutex.Lock()
	confirm, ok := c.pending[tag]
	if ok {
		delete(c.pending, tag)
	}
	c.mutex.Unlock()
	if !ok {
		return
	}

	switch {
	case nacked:
		confirm.result <- Nacked
	case confirm.returned:
		confirm.result <- Unroutable
	default:
		confirm.result <- nil
	}
}

// To drop all pending confirms and reject new ones. The waiting senders get `ConnectionLost`.
func (c *amqpConfirms) close() {
	c.mutex.Lock()
	pending := c.pending
	c.pending = nil
	c.mutex.Unlock()
	for _, confirm := range pending {
		confirm.result <- ConnectionLost
	}
}

// To get the string headers except the internal sequence header. Headers are sorted by names.
func amqpGetHeaders(table amqp.Table) []MsgHeader {
	if len(table) == 0 {
		return nil
	}
	headers := make([]MsgHeader, 0, len(table))
	for name, value := range table {
		if name == amqpSeqHeader {
			continue
		}
		if value, ok := value.(string); ok {
			headers = append(headers, MsgHeader{Name: name, Value: value})
		}
	}
	if len(headers) == 0 {
		return nil
	}
	slices.SortFunc(headers, func(a, b MsgHeader) int { return strings.Compare(a.Name, b.Name) })
	return headers
}
