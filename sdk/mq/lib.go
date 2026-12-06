/*
Package mq manages queues for applications and networks.

For applications, the `ApplicationMgr` manages the following kind of queues:
  - uldata: uplink data from the broker to the application.
  - dldata: downlink data from the application to the broker.
  - dldata-resp: the response of downlink data.
  - dldata-result: the data process result from the network.

For networks, the `NetworkMgr` manages the following kind of queues:
  - uldata: device uplink data from the network to the broker.
  - dldata: downlink data from the broker to the network.
  - dldata-result: the data process result from the network.
  - ctrl: the control messages from the broker to the network

Messages are sent with the format of `Options.Format`. Received messages are decoded by their
content types, so the managers can receive both JSON and Protobuf messages.

The trace context of the context of sending functions is propagated with message headers, and
the context of receiving handlers contains the consumer span of the message. These work only after
setting up the OpenTelemetry tracer provider and the propagator such as `telemetry.Init()`.
*/
package mq

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"sync"
	"time"

	gmq "github.com/woofdogtw/sylvia-iot-go/general-mq"

	"github.com/woofdogtw/sylvia-iot-go/sdk/internal/otelutil"
)

// Connection pool. The key is `host` of the message broker (and the prefetch for MQTT).
type ConnectionPool struct {
	connections map[string]*counterConnection
	mutex       sync.Mutex
}

// Detail queue connection status.
type DataMqStatus struct {
	// For `uldata`.
	UlData gmq.Status
	// For `dldata`.
	DlData gmq.Status
	// For `dldata-resp`.
	DlDataResp gmq.Status
	// For `dldata-result`.
	DlDataResult gmq.Status
	// For `ctrl`.
	Ctrl gmq.Status
}

// The options of the application/network manager.
type Options struct {
	// The associated unit ID of the application/network. Empty for public network.
	UnitID string `json:"unitId"`
	// The associated unit code of the application/network. Empty for public network.
	UnitCode string `json:"unitCode"`
	// The associated application/network ID.
	ID string `json:"id"`
	// The associated application/network code.
	Name string `json:"name"`
	// AMQP prefetch option and MQTT receive maximum option.
	//
	// Default or zero value is `100`.
	Prefetch uint16 `json:"prefetch"`
	// AMQP persistent option.
	Persistent bool `json:"persistent"`
	// MQTT shared queue prefix option.
	SharedPrefix string `json:"sharedPrefix"`
	// The message format sent to the broker. Messages from the broker are decoded by their content
	// types.
	//
	// Default is `FormatJSON`.
	Format Format `json:"format"`
	// TLS configuration of the connection. Use `nil` for the default configuration.
	//
	// The connection is shared by managers with the same host (and the prefetch for MQTT), so the
	// configuration of the first manager is used.
	TLSConfig *tls.Config `json:"-"`
}

// The format of queue messages.
type Format int

// Application/Network Manager status.
type MgrStatus int

// The connection with queue counter.
type counterConnection struct {
	connection gmq.GmqConnection
	counter    int
	mutex      sync.Mutex
	connType   connectionType
}

// The created data queues.
type dataQueues struct {
	// `[prefix].[unit].[code].uldata`.
	uldata gmq.GmqQueue
	// `[prefix].[unit].[code].dldata`.
	dldata gmq.GmqQueue
	// `[prefix].[unit].[code].dldata-resp`: for applications only. `nil` for networks.
	dldataResp gmq.GmqQueue
	// `[prefix].[unit].[code].dldata-result`.
	dldataResult gmq.GmqQueue
	// `[prefix].[unit].[code].ctrl`: for networks only. `nil` for applications.
	ctrl gmq.GmqQueue
}

// The manager status with subscribers.
type mgrStatusCell struct {
	mutex  sync.Mutex
	status MgrStatus
	nextID int
	subs   map[int]chan MgrStatus
	// To serialize status change notifications to the handler.
	notifyMutex sync.Mutex
}

// To identify shared connection type.
type connectionType int

// Message formats.
const (
	// JSON format. Messages without the content type are also JSON.
	FormatJSON Format = iota
	// Protobuf format. See `proto/sylvia-iot-sdk.proto` and the `msg` package.
	FormatProtobuf
)

// Content types.
const (
	// The content type of JSON messages. Messages without the content type are also JSON.
	ContentTypeJSON = "application/json"
	// The content type of Protobuf messages.
	ContentTypeProtobuf = "application/x-protobuf"
)

// Manager status.
const (
	// One or more queues are not connected.
	NotReady MgrStatus = iota
	// All queues are connected.
	Ready
)

// Constants.
const (
	// Default AMQP prefetch and MQTT receive maximum.
	defPrefetch = 100
)

// Connection type.
const (
	connTypeAmqp connectionType = iota
	connTypeMqtt
)

// Error response.
const (
	errParamCorrID = "the `CorrelationID` must be a non-empty string"
	errParamData   = "the `Data` must be a hex string"
	errParamDataID = "the `DataID` must be a non-empty string"
	errParamAppDev = "one of `DeviceID` or [`NetworkCode`, `NetworkAddr`] pair must be provided with non-empty string"
	errParamNetDev = "`NetworkAddr` must be a non-empty string"
)

// Constants.
var (
	// Support application/network host schemes.
	SupportSchemes = []string{"amqp", "amqps", "mqtt", "mqtts"}
)

func NewConnectionPool() *ConnectionPool {
	return &ConnectionPool{
		connections: map[string]*counterConnection{},
	}
}

func (p *ConnectionPool) ForceClear() {
	p.mutex.Lock()
	for _, conn := range p.connections {
		c := conn
		go func() { _ = c.connection.Close() }()
	}
	p.connections = map[string]*counterConnection{}
	p.mutex.Unlock()
}

// To get the name used in APIs and configurations: `json` or `protobuf`.
func (f Format) String() string {
	switch f {
	case FormatJSON:
		return "json"
	case FormatProtobuf:
		return "protobuf"
	}
	return "unknown"
}

func (f Format) MarshalText() ([]byte, error) {
	switch f {
	case FormatJSON, FormatProtobuf:
		return []byte(f.String()), nil
	}
	return nil, fmt.Errorf("unknown format %d", int(f))
}

func (f *Format) UnmarshalText(text []byte) error {
	format, err := ParseFormat(string(text))
	if err != nil {
		return err
	}
	*f = format
	return nil
}

// To get the content type of sent messages. JSON messages have no content type.
func (f Format) ContentType() string {
	if f == FormatProtobuf {
		return ContentTypeProtobuf
	}
	return ""
}

func (s MgrStatus) String() string {
	switch s {
	case NotReady:
		return "not ready"
	case Ready:
		return "ready"
	}
	return "unknown"
}

// To parse the name used in APIs and configurations: `json` or `protobuf`.
func ParseFormat(name string) (Format, error) {
	switch name {
	case "json":
		return FormatJSON, nil
	case "protobuf":
		return FormatProtobuf, nil
	}
	return FormatJSON, fmt.Errorf("unknown format %s", name)
}

// To get the format of the received message. No content type means JSON. Returns `false` for
// unknown content types.
func FormatFromContentType(contentType string) (Format, bool) {
	switch contentType {
	case "", ContentTypeJSON:
		return FormatJSON, true
	case ContentTypeProtobuf, "application/protobuf":
		return FormatProtobuf, true
	}
	return FormatJSON, false
}

func (c *counterConnection) add(count int) {
	c.mutex.Lock()
	c.counter += count
	c.mutex.Unlock()
}

// The utility function for creating application/network queue.
func newDataQueues(
	conn *counterConnection,
	opts Options,
	prefix string,
	isNetwork bool,
) (*dataQueues, error) {
	if opts.UnitID == "" {
		if opts.UnitCode != "" {
			return nil, errors.New("UnitID and UnitCode must both empty or non-empty")
		}
	} else {
		if opts.UnitCode == "" {
			return nil, errors.New("UnitID and UnitCode must both empty or non-empty")
		}
	}
	if opts.ID == "" {
		return nil, errors.New("`ID` cannot be empty")
	}
	if opts.Name == "" {
		return nil, errors.New("`Name` cannot be empty")
	}

	unit := opts.UnitCode
	if unit == "" {
		unit = "_"
	}

	// To create a queue with the suffix name and the receiver flag.
	var newQueue func(suffix string, isRecv bool) (gmq.GmqQueue, error)
	switch conn.connType {
	case connTypeAmqp:
		c, ok := conn.connection.(*gmq.AmqpConnection)
		if !ok {
			return nil, errors.New("connection is not *AmqpConnection")
		}
		prefetch := prefetchValue(opts.Prefetch)
		newQueue = func(suffix string, isRecv bool) (gmq.GmqQueue, error) {
			return gmq.NewAmqpQueue(gmq.AmqpQueueOptions{
				Name:       fmt.Sprintf("%s.%s.%s.%s", prefix, unit, opts.Name, suffix),
				IsRecv:     isRecv,
				Reliable:   true,
				Persistent: opts.Persistent,
				Prefetch:   prefetch,
			}, c)
		}
	case connTypeMqtt:
		c, ok := conn.connection.(*gmq.MqttConnection)
		if !ok {
			return nil, errors.New("connection is not *MqttConnection")
		}
		newQueue = func(suffix string, isRecv bool) (gmq.GmqQueue, error) {
			return gmq.NewMqttQueue(gmq.MqttQueueOptions{
				Name:         fmt.Sprintf("%s.%s.%s.%s", prefix, unit, opts.Name, suffix),
				IsRecv:       isRecv,
				Reliable:     true,
				SharedPrefix: opts.SharedPrefix,
			}, c)
		}
	default:
		return nil, errors.New("unknown shared connection type")
	}

	queues := &dataQueues{}
	var err error
	if queues.uldata, err = newQueue("uldata", !isNetwork); err != nil {
		return nil, err
	} else if queues.dldata, err = newQueue("dldata", isNetwork); err != nil {
		return nil, err
	} else if queues.dldataResult, err = newQueue("dldata-result", !isNetwork); err != nil {
		return nil, err
	}
	if isNetwork {
		if queues.ctrl, err = newQueue("ctrl", true); err != nil {
			return nil, err
		}
	} else if queues.dldataResp, err = newQueue("dldata-resp", true); err != nil {
		return nil, err
	}
	return queues, nil
}

func newMgrStatusCell() *mgrStatusCell {
	return &mgrStatusCell{status: NotReady, subs: map[int]chan MgrStatus{}}
}

func (c *mgrStatusCell) get() MgrStatus {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	return c.status
}

// To set the status. Returns `true` if the status is changed.
func (c *mgrStatusCell) set(status MgrStatus) bool {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	if c.status == status {
		return false
	}
	c.status = status
	for _, ch := range c.subs {
		notifyLatest(ch, status)
	}
	return true
}

// To subscribe the status. The channel receives the current status first and then keeps the latest
// status only.
func (c *mgrStatusCell) subscribe() (<-chan MgrStatus, func()) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	id := c.nextID
	c.nextID++
	ch := make(chan MgrStatus, 1)
	ch <- c.status
	c.subs[id] = ch
	return ch, func() {
		c.mutex.Lock()
		delete(c.subs, id)
		c.mutex.Unlock()
	}
}

// To wait for `Ready`. Returns `gmq.ConnectTimeout` for the timeout and the context error when
// `ctx` is done. `timeout` less than or equal to zero means no timeout except `ctx`.
func (c *mgrStatusCell) waitReady(ctx context.Context, timeout time.Duration) error {
	ch, unsub := c.subscribe()
	defer unsub()
	var timer <-chan time.Time
	if timeout > 0 {
		t := time.NewTimer(timeout)
		defer t.Stop()
		timer = t.C
	}
	for {
		select {
		case status := <-ch:
			if status == Ready {
				return nil
			}
		case <-timer:
			return gmq.ConnectTimeout
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// To update the status from queue statuses and notify the handler if it is changed. Notifications
// are serialized to keep the order.
func (c *mgrStatusCell) update(queues []gmq.GmqQueue, notify func(MgrStatus)) {
	c.notifyMutex.Lock()
	defer c.notifyMutex.Unlock()
	status := Ready
	for _, q := range queues {
		if q.Status() != gmq.Connected {
			status = NotReady
			break
		}
	}
	if c.set(status) {
		notify(status)
	}
}

// To replace the buffered value of the channel with the latest value.
func notifyLatest[T any](ch chan T, value T) {
	for {
		select {
		case ch <- value:
			return
		default:
		}
		select {
		case <-ch:
		default:
		}
	}
}

// Utility function to get the message queue connection instance. A new connection will be created
// if the key (see `connKey()`) does not exist.
func getConnection(
	pool *ConnectionPool,
	hostUri url.URL,
	tlsConfig *tls.Config,
	prefetch uint16,
) (*counterConnection, string, error) {
	if pool == nil {
		return nil, "", errors.New("connection pool is nil")
	}
	prefetch = prefetchValue(prefetch)
	key := connKey(hostUri, prefetch)

	pool.mutex.Lock()
	defer pool.mutex.Unlock()

	if conn := pool.connections[key]; conn != nil {
		return conn, key, nil
	}

	var conn *counterConnection
	switch hostUri.Scheme {
	case "amqp", "amqps":
		opts := gmq.AmqpConnectionOptions{
			URI:       hostUri.String(),
			TLSConfig: tlsConfig,
		}
		c, err := gmq.NewAmqpConnection(opts)
		if err != nil {
			return nil, "", err
		}
		_ = c.Connect()
		conn = &counterConnection{connection: c, connType: connTypeAmqp}
	case "mqtt", "mqtts":
		opts := gmq.MqttConnectionOptions{
			URI:            hostUri.String(),
			ReceiveMaximum: prefetch,
			TLSConfig:      tlsConfig,
		}
		c, err := gmq.NewMqttConnection(opts)
		if err != nil {
			return nil, "", err
		}
		_ = c.Connect()
		conn = &counterConnection{connection: c, connType: connTypeMqtt}
	default:
		return nil, "", errors.New("unsupport scheme " + hostUri.Scheme)
	}
	pool.connections[key] = conn
	return conn, key, nil
}

// Utility function to remove connection from the pool if the reference count meet zero.
func removeConnection(pool *ConnectionPool, key string, count int) error {
	pool.mutex.Lock()

	conn, ok := pool.connections[key]
	if !ok {
		pool.mutex.Unlock()
		return nil
	}
	conn.mutex.Lock()
	conn.counter -= count
	if conn.counter > 0 {
		conn.mutex.Unlock()
		pool.mutex.Unlock()
		return nil
	}
	conn.mutex.Unlock()
	delete(pool.connections, key)
	pool.mutex.Unlock()

	return conn.connection.Close()
}

// To get the key of the connection pool. AMQP uses the URL because each queue has its prefetch.
// MQTT also uses the prefetch because it is the receive maximum of the whole connection.
func connKey(hostUri url.URL, prefetch uint16) string {
	switch hostUri.Scheme {
	case "mqtt", "mqtts":
		return fmt.Sprintf("%s %d", hostUri.String(), prefetch)
	}
	return hostUri.String()
}

// To get the prefetch value or the default value.
func prefetchValue(prefetch uint16) uint16 {
	if prefetch == 0 {
		return defPrefetch
	}
	return prefetch
}

// To check the message size and send the message in the background. The trace context of `ctx`
// is propagated with message headers. The background sending is not canceled with `ctx`.
func sendMsg(ctx context.Context, queue gmq.GmqQueue, format Format, payload []byte) error {
	props := gmq.MsgProps{
		ContentType: format.ContentType(),
		Headers:     otelutil.MqHeaders(ctx),
	}
	if err := queue.CheckMsgSize(len(payload), props); err != nil {
		return err
	}
	ctx = context.WithoutCancel(ctx)
	go func() {
		_ = queue.SendMsg(ctx, payload, props)
	}()
	return nil
}

// To convert a JSON object to bytes. Returns `nil` for `nil` objects.
func jsonToBytes(value map[string]any) []byte {
	if value == nil {
		return nil
	}
	b, _ := json.Marshal(value)
	return b
}

// To convert bytes to a JSON object. Returns `nil` for `nil` bytes.
func bytesToJSON(b []byte) (map[string]any, error) {
	if b == nil {
		return nil, nil
	}
	var value map[string]any
	if err := json.Unmarshal(b, &value); err != nil {
		return nil, err
	}
	if value == nil {
		return nil, errors.New("not a JSON object")
	}
	return value, nil
}

// To parse an RFC 3339 time string to UTC time.
func parseTime(value string) (time.Time, error) {
	t, err := time.Parse(time.RFC3339Nano, value)
	if err != nil {
		return t, err
	}
	return t.UTC(), nil
}

// To pointer of the non-empty string. Returns `nil` for empty strings.
func optString(value string) *string {
	if value == "" {
		return nil
	}
	return &value
}
