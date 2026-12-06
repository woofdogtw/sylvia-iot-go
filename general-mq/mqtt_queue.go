package gmq

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/eclipse/paho.golang/paho"
)

// Manages a MQTT queue.
type MqttQueue struct {
	// Options of the queue.
	opts MqttQueueOptions
	// The topic of the queue.
	topic string
	// The associated `MqttConnection`. Cannot be nil.
	conn *MqttConnection
	// Queue status.
	status *statusCell
	// The queue errors.
	errors *errorBroadcaster
	// Mutex for `stop`.
	mutex sync.Mutex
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
type MqttQueueOptions struct {
	// The queue name that is used to map a MQTT topic.
	//
	// The pattern is `QueueNamePattern`.
	Name string
	// `true` for the receiver and `false` for the sender.
	IsRecv bool
	// Reliable by using QoS 1. `SendMsg()` waits for the PUBACK.
	Reliable bool
	// `true` for broadcast and `false` for unicast.
	//
	// `Note`: the unicast queue relies on `shared queue`. See the `SharedPrefix` option.
	Broadcast bool
	// Time in milliseconds from disconnection to reconnection.
	//
	// Default or zero value is `1000`.
	ReconnectMS uint64
	// Used for `broadcast=false`.
	SharedPrefix string
	// Time in milliseconds to wait for the PUBACK of a reliable sender.
	//
	// Default or zero value is `10000`.
	ConfirmTimeoutMS uint64
}

// The MQTT `Message` implementation.
type mqttMessage struct {
	// The client that receives the packet to send the acknowledgement.
	client *paho.Client
	// Hold the Publish packet.
	packet *paho.Publish
	// The packet has been acknowledged.
	acked atomic.Bool
}

// MQTT reason codes.
const (
	// The PUBACK reason code of no matching subscribers.
	mqttNoMatchingSubscribers = 0x10
	// The minimum reason code of failures.
	mqttFailure = 0x80
)

var _ GmqQueue = (*MqttQueue)(nil)
var _ Message = (*mqttMessage)(nil)
var _ mqttPacketHandler = (*MqttQueue)(nil)

// Create a queue instance.
func NewMqttQueue(opts MqttQueueOptions, conn *MqttConnection) (*MqttQueue, error) {
	if conn == nil {
		return nil, errors.New("give nil MqttConnection")
	} else if opts.Name == "" {
		return nil, errors.New("queue name cannot be empty")
	} else if !nameValidate(opts.Name) {
		return nil, fmt.Errorf("queue name %s is not match %s", opts.Name, QueueNamePattern)
	}
	if opts.ReconnectMS == 0 {
		opts.ReconnectMS = defReconnTimeMS
	}
	if opts.ConfirmTimeoutMS == 0 {
		opts.ConfirmTimeoutMS = defConfirmTimeoutMS
	}

	topic := opts.Name
	if opts.IsRecv && !opts.Broadcast && opts.SharedPrefix != "" {
		topic = opts.SharedPrefix + opts.Name
	}
	return &MqttQueue{
		opts:   opts,
		topic:  topic,
		conn:   conn,
		status: newStatusCell(Closed),
		errors: newErrorBroadcaster(),
	}, nil
}

func (q *MqttQueue) Name() string {
	return q.opts.Name
}

func (q *MqttQueue) IsRecv() bool {
	return q.opts.IsRecv
}

func (q *MqttQueue) Status() Status {
	return q.status.get()
}

func (q *MqttQueue) SubscribeStatus() (<-chan Status, func()) {
	return q.status.subscribe()
}

func (q *MqttQueue) SubscribeErrors() (<-chan error, func()) {
	return q.errors.subscribe()
}

func (q *MqttQueue) SetHandler(handler QueueEventHandler) {
	q.handlerMutex.Lock()
	q.handler = handler
	q.handlerMutex.Unlock()
}

func (q *MqttQueue) SetMsgHandler(handler QueueMessageHandler) error {
	if handler == nil {
		return errors.New("cannot use nil message handler")
	}
	q.msgHandlerMutex.Lock()
	q.msgHandler = handler
	q.msgHandlerMutex.Unlock()
	return nil
}

func (q *MqttQueue) Connect() error {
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

func (q *MqttQueue) ConnectAsync(ctx context.Context, timeout time.Duration) error {
	return connectAndWait(ctx, timeout, q.status, q.errors, q.Connect)
}

func (q *MqttQueue) Close() error {
	q.mutex.Lock()
	if q.stop == nil {
		q.mutex.Unlock()
		return nil
	}
	close(q.stop)
	q.stop = nil
	q.status.set(Closing)
	q.mutex.Unlock()

	var err error
	if q.opts.IsRecv {
		q.conn.removePacketHandler(q.opts.Name)
		if client := q.conn.getRawConnection(); client != nil && !mqttClientDone(client) {
			ctx, cancel := context.WithTimeout(context.Background(), q.conn.opts.connectTimeout)
			_, err = client.Unsubscribe(ctx, &paho.Unsubscribe{Topics: []string{q.topic}})
			cancel()
		}
	}

	q.status.set(Closed)
	q.notifyStatus(Closed)
	return err
}

func (q *MqttQueue) CheckMsgSize(payloadLen int, props MsgProps) error {
	size := mqttPublishPacketSize(len(q.topic), mqttPropsLen(props), payloadLen, q.qos())
	if size > int(q.conn.getMaxOutgoingSize()) {
		return PacketTooLarge
	}
	return nil
}

func (q *MqttQueue) SendMsg(ctx context.Context, payload []byte, props MsgProps) error {
	if q.opts.IsRecv {
		return QueueIsReceiver
	}
	// The broker closes the connection for an oversized packet, and the messages pending in the
	// connection will be lost.
	if err := q.CheckMsgSize(len(payload), props); err != nil {
		return err
	} else if q.status.get() != Connected {
		return NotConnected
	}
	client := q.conn.getRawConnection()
	if client == nil {
		return NotConnected
	}

	packet := &paho.Publish{QoS: q.qos(), Topic: q.topic, Payload: payload}
	if props.ContentType != "" || len(props.Headers) > 0 {
		packet.Properties = &paho.PublishProperties{ContentType: props.ContentType}
		for _, h := range props.Headers {
			packet.Properties.User.Add(h.Name, h.Value)
		}
	}
	if !q.opts.Reliable {
		_, err := client.Publish(ctx, packet)
		return err
	}

	confirmCtx, cancel := context.WithTimeout(ctx,
		time.Duration(q.opts.ConfirmTimeoutMS)*time.Millisecond)
	defer cancel()
	resp, err := client.Publish(confirmCtx, packet)
	switch {
	case resp != nil && resp.ReasonCode >= mqttFailure:
		return Nacked
	case err == nil && resp != nil && resp.ReasonCode == mqttNoMatchingSubscribers:
		// Broadcast messages without receivers are not errors.
		if q.opts.Broadcast {
			return nil
		}
		return Unroutable
	case err == nil:
		return nil
	case ctx.Err() != nil:
		return ctx.Err()
	case confirmCtx.Err() != nil:
		return ConfirmTimeout
	case errors.Is(err, paho.ErrInvalidArguments):
		return err
	}
	return ConnectionLost
}

// Get handler with mutex.
func (q *MqttQueue) getHandler() QueueEventHandler {
	q.handlerMutex.RLock()
	defer q.handlerMutex.RUnlock()
	return q.handler
}

// Get message handler with mutex.
func (q *MqttQueue) getMsgHandler() QueueMessageHandler {
	q.msgHandlerMutex.RLock()
	defer q.msgHandlerMutex.RUnlock()
	return q.msgHandler
}

// The error handling.
func (q *MqttQueue) onError(err error) {
	q.errors.send(err)
	if handler := q.getHandler(); handler != nil {
		go handler.OnError(q, err)
	}
}

// To notify the status to the handler.
func (q *MqttQueue) notifyStatus(status Status) {
	if handler := q.getHandler(); handler != nil {
		go handler.OnStatus(q, status)
	}
}

// To get the associated QoS.
func (q *MqttQueue) qos() byte {
	if q.opts.Reliable {
		return 1
	}
	return 0
}

func (q *MqttQueue) onPublish(client *paho.Client, packet *paho.Publish) {
	handler := q.getMsgHandler()
	if handler == nil {
		_ = client.Ack(packet)
		return
	}
	go handler.OnMessage(q, &mqttMessage{client: client, packet: packet})
}

// The event loop to manage and monitor the queue.
func (q *MqttQueue) eventLoop(stop <-chan struct{}) {
	reconnect := time.Duration(q.opts.ReconnectMS) * time.Millisecond
	for {
		if !waitStatus(q.conn.status, stop, func(s Status) bool { return s == Connected }) {
			return
		}

		if q.opts.IsRecv {
			q.conn.addPacketHandler(q.opts.Name, q)
			client := q.conn.getRawConnection()
			if client == nil {
				if !sleepOrStop(reconnect, stop) {
					return
				}
				continue
			}
			if err := q.subscribe(client, stop); err != nil {
				q.conn.removePacketHandler(q.opts.Name)
				select {
				case <-stop:
					return
				default:
				}
				q.onError(err)
				if !sleepOrStop(reconnect, stop) {
					return
				}
				continue
			}
		}

		if !q.status.setIf(Connected, notClosing) {
			return
		}
		q.notifyStatus(Connected)

		if !waitStatus(q.conn.status, stop, func(s Status) bool { return s != Connected }) {
			return
		}
		if !q.status.setIf(Connecting, notClosing) {
			return
		}
		q.notifyStatus(Connecting)
	}
}

// To subscribe the topic and wait for the SUBACK.
func (q *MqttQueue) subscribe(client *paho.Client, stop <-chan struct{}) error {
	ctx, cancel := context.WithTimeout(context.Background(), q.conn.opts.connectTimeout)
	defer cancel()
	go func() {
		select {
		case <-stop:
			cancel()
		case <-ctx.Done():
		}
	}()

	_, err := client.Subscribe(ctx, &paho.Subscribe{
		Subscriptions: []paho.SubscribeOptions{{Topic: q.topic, QoS: q.qos()}},
	})
	if err != nil && errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return ConfirmTimeout
	}
	return err
}

func (m *mqttMessage) Payload() []byte {
	return m.packet.Payload
}

func (m *mqttMessage) ContentType() string {
	if m.packet.Properties == nil {
		return ""
	}
	return m.packet.Properties.ContentType
}

func (m *mqttMessage) Headers() []MsgHeader {
	if m.packet.Properties == nil || len(m.packet.Properties.User) == 0 {
		return nil
	}
	headers := make([]MsgHeader, 0, len(m.packet.Properties.User))
	for _, p := range m.packet.Properties.User {
		headers = append(headers, MsgHeader{Name: p.Key, Value: p.Value})
	}
	return headers
}

func (m *mqttMessage) Ack() error {
	return m.sendAck()
}

// MQTT has no negative acknowledgement to requeue messages, so this acknowledges and drops the
// message to release the receive quota.
func (m *mqttMessage) Nack() error {
	return m.sendAck()
}

// To acknowledge the packet once. The acknowledgement is skipped after the connection that
// receives the packet is closed, and the broker will send the message again with the persistent
// session.
func (m *mqttMessage) sendAck() error {
	if m.acked.Swap(true) || mqttClientDone(m.client) {
		return nil
	}
	if err := m.client.Ack(m.packet); err != nil && !errors.Is(err, paho.ErrPacketNotFound) {
		return err
	}
	return nil
}

// To calculate the length of the properties of the Publish packet.
func mqttPropsLen(props MsgProps) int {
	length := 0
	// Content type: identifier (1 byte) + string length (2 bytes) + string.
	if props.ContentType != "" {
		length += 1 + 2 + len(props.ContentType)
	}
	// User property: identifier (1 byte) + key length (2 bytes) + key + value length (2 bytes) +
	// value.
	for _, h := range props.Headers {
		length += 1 + 2 + len(h.Name) + 2 + len(h.Value)
	}
	return length
}

// To calculate the size of the Publish packet.
func mqttPublishPacketSize(topicLen, propsLen, payloadLen int, qos byte) int {
	// Topic length (2 bytes) + topic + packet identifier (QoS > 0) + properties length +
	// properties + payload.
	length := 2 + topicLen + mqttVarIntLen(propsLen) + propsLen + payloadLen
	if qos > 0 {
		length += 2
	}
	// Fixed header (1 byte) + the Remaining Length field.
	return 1 + mqttVarIntLen(length) + length
}

// The number of bytes of a variable byte integer.
func mqttVarIntLen(value int) int {
	switch {
	case value < 128:
		return 1
	case value < 16_384:
		return 2
	case value < 2_097_152:
		return 3
	}
	return 4
}
