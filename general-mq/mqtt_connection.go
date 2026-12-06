package gmq

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"maps"
	"math"
	"net"
	"strconv"
	"sync"
	"time"

	randomString "github.com/delphinus/random-string"
	"github.com/eclipse/paho.golang/packets"
	"github.com/eclipse/paho.golang/paho"
	"github.com/eclipse/paho.golang/paho/session/state"
)

// Manages an MQTT connection.
type MqttConnection struct {
	// Options of the connection.
	opts mqttInnerOptions
	// Connection status.
	status *statusCell
	// The connection errors.
	errors *errorBroadcaster
	// Mutex for `client`, `netConn`, `stop`, `loopDone`, `session` and `maxOutgoingSize`.
	mutex sync.Mutex
	// Hold the client instance of the current connection.
	client *paho.Client
	// The network connection of `client`.
	netConn net.Conn
	// Closed to stop the event loop. `nil` if the event loop is not running.
	stop chan struct{}
	// Closed when the event loop exits.
	loopDone chan struct{}
	// The session state that is shared by connections for the persistent session.
	session *state.State
	// Maximum outgoing packet size in bytes, the smaller one of the option and the broker limit.
	maxOutgoingSize uint32
	// Event handlers.
	handlers map[string]ConnectionHandler
	// Handler mutex.
	handlersMutex sync.RWMutex
	// Publish packet handlers. The key is the queue name.
	//
	// Because MQTT is connection-driven, the receiver `MqttQueue` queues must register a handler to
	// receive Publish packets.
	packetHandlers map[string]mqttPacketHandler
	// Packet handler mutex.
	packetHandlersMutex sync.RWMutex
}

// The connection options.
type MqttConnectionOptions struct {
	// Connection URI. Use `mqtt|mqtts://username:password@host:port` format.
	//
	// Default is `mqtt://localhost`.
	URI string
	// Connection timeout in milliseconds.
	//
	// Default or zero value is `3000`.
	ConnectTimeoutMS uint64
	// Time in milliseconds from disconnection to reconnection.
	//
	// Default or zero value is `1000`.
	ReconnectMS uint64
	// Client identifier. Empty to generate a random client identifier.
	ClientID string
	// Do not clean session flag. `true` keeps the session in the broker for reconnection. The first
	// connection always starts a new session because the local session state is in memory.
	//
	// `Note`: this is not stable.
	NotCleanSession bool
	// Maximum packet size in bytes for both incoming and outgoing packets. The outgoing limit is
	// also limited by the broker.
	//
	// Default or zero value is `1048576` (1 MiB).
	MaxPacketSize uint32
	// The maximum number of received QoS 1 messages that are not acknowledged. The broker stops
	// sending messages until the receivers call `Message.Ack()`.
	//
	// Default or zero value uses the broker limit.
	ReceiveMaximum uint16
	// TLS configuration for `mqtts`. Use `nil` for the default configuration.
	TLSConfig *tls.Config
}

// The validated options for management.
type mqttInnerOptions struct {
	// The parsed URI.
	uri mqttURI
	// Connection timeout.
	connectTimeout time.Duration
	// Time from disconnection to reconnection.
	reconnect time.Duration
	// Client ID.
	clientID string
	// The clean session flag.
	cleanSession bool
	// Maximum packet size in bytes.
	maxPacketSize uint32
	// The maximum number of received QoS 1 messages that are not acknowledged.
	receiveMaximum uint16
	// TLS configuration.
	tlsConfig *tls.Config
}

// Parsed URI information.
type mqttURI struct {
	tls      bool
	host     string
	port     int
	username string
	password string
}

// Packet handler definitions.
type mqttPacketHandler interface {
	// For Publish packets. Use the `client` to acknowledge the packet.
	onPublish(client *paho.Client, packet *paho.Publish)
}

// Constants.
const (
	// The accepted pattern of the client identifier.
	mqttClientIDPattern = "^[0-9A-Za-z-]{1,23}$"
	// Default maximum packet size in bytes.
	defMaxPacketSize = 1024 * 1024
	// Keep alive in seconds.
	mqttKeepAlive = 60
	// The session expiry interval of the persistent session.
	mqttPersistentExpiry = math.MaxUint32
	// The interval to send acknowledgements in order.
	mqttSendAcksInterval = 10 * time.Millisecond
	// The packet timeout of paho. Timeouts are controlled by contexts.
	mqttPacketTimeout = time.Duration(math.MaxInt64)
)

var (
	// Scheme to port.
	mqttSchemePorts = map[string]int{
		"mqtt":  1883,
		"mqtts": 8883,
	}

	// Pre-compiled regex for client ID validation.
	mqttClientIDRegex = regexp2MustCompile(mqttClientIDPattern)
)

var _ GmqConnection = (*MqttConnection)(nil)

// Create a MQTT connection instance.
func NewMqttConnection(opts MqttConnectionOptions) (*MqttConnection, error) {
	if opts.URI == "" {
		opts.URI = "mqtt://localhost"
	}
	uri, err := mqttParseURI(opts.URI)
	if err != nil {
		return nil, err
	}
	if opts.ConnectTimeoutMS == 0 {
		opts.ConnectTimeoutMS = defConnTimeoutMS
	}
	if opts.ReconnectMS == 0 {
		opts.ReconnectMS = defReconnTimeMS
	}
	if opts.ClientID != "" {
		if !mqttClientIDValidate(opts.ClientID) {
			return nil, fmt.Errorf("client ID %s is not match %s", opts.ClientID,
				mqttClientIDPattern)
		}
	} else {
		opts.ClientID = fmt.Sprintf("general-mq-%s", randomString.Generate(12))
	}
	if opts.MaxPacketSize == 0 {
		opts.MaxPacketSize = defMaxPacketSize
	}

	return &MqttConnection{
		opts: mqttInnerOptions{
			uri:            uri,
			connectTimeout: time.Duration(opts.ConnectTimeoutMS) * time.Millisecond,
			reconnect:      time.Duration(opts.ReconnectMS) * time.Millisecond,
			clientID:       opts.ClientID,
			cleanSession:   !opts.NotCleanSession,
			maxPacketSize:  opts.MaxPacketSize,
			receiveMaximum: opts.ReceiveMaximum,
			tlsConfig:      opts.TLSConfig,
		},
		status:          newStatusCell(Closed),
		errors:          newErrorBroadcaster(),
		maxOutgoingSize: opts.MaxPacketSize,
		handlers:        map[string]ConnectionHandler{},
		packetHandlers:  map[string]mqttPacketHandler{},
	}, nil
}

func (c *MqttConnection) Status() Status {
	return c.status.get()
}

func (c *MqttConnection) SubscribeStatus() (<-chan Status, func()) {
	return c.status.subscribe()
}

func (c *MqttConnection) SubscribeErrors() (<-chan error, func()) {
	return c.errors.subscribe()
}

func (c *MqttConnection) AddHandler(handler ConnectionHandler) string {
	id := randomString.Generate(idSize)
	c.handlersMutex.Lock()
	c.handlers[id] = handler
	c.handlersMutex.Unlock()
	return id
}

func (c *MqttConnection) RemoveHandler(id string) {
	c.handlersMutex.Lock()
	delete(c.handlers, id)
	c.handlersMutex.Unlock()
}

func (c *MqttConnection) Connect() error {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	if c.stop != nil {
		return nil
	}
	c.stop = make(chan struct{})
	c.loopDone = make(chan struct{})
	// Keep one session state for reconnection.
	if !c.opts.cleanSession {
		c.session = state.NewInMemory()
	}
	c.status.set(Connecting)
	go c.eventLoop(c.stop, c.loopDone, c.session)
	return nil
}

func (c *MqttConnection) ConnectAsync(ctx context.Context, timeout time.Duration) error {
	return connectAndWait(ctx, timeout, c.status, c.errors, c.Connect)
}

func (c *MqttConnection) Close() error {
	c.mutex.Lock()
	if c.stop == nil {
		c.mutex.Unlock()
		return nil
	}
	close(c.stop)
	c.stop = nil
	c.status.set(Closing)
	client := c.client
	netConn := c.netConn
	c.client = nil
	c.netConn = nil
	loopDone := c.loopDone
	session := c.session
	c.session = nil
	c.mutex.Unlock()

	// Send a clean DISCONNECT so the broker deregisters this client (including shared
	// subscriptions) immediately. The deadline prevents blocking on a broken connection.
	var err error
	if client != nil && !mqttClientDone(client) {
		_ = netConn.SetWriteDeadline(time.Now().Add(c.opts.connectTimeout))
		err = client.Disconnect(&paho.Disconnect{ReasonCode: 0})
	}
	timer := time.NewTimer(c.opts.connectTimeout)
	select {
	case <-loopDone:
	case <-timer.C:
	}
	timer.Stop()
	if session != nil {
		_ = session.Close()
	}

	c.status.set(Closed)
	c.notifyStatus(Closed)
	return err
}

// To add a packet handler for `MqttQueue`. The `name` is the queue name.
func (c *MqttConnection) addPacketHandler(name string, handler mqttPacketHandler) {
	c.packetHandlersMutex.Lock()
	c.packetHandlers[name] = handler
	c.packetHandlersMutex.Unlock()
}

// To remove a packet handler. The `name` is the queue name.
func (c *MqttConnection) removePacketHandler(name string) {
	c.packetHandlersMutex.Lock()
	delete(c.packetHandlers, name)
	c.packetHandlersMutex.Unlock()
}

// To get the maximum outgoing packet size in bytes.
func (c *MqttConnection) getMaxOutgoingSize() uint32 {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	return c.maxOutgoingSize
}

// To get the raw MQTT client instance for topic operations such as subscribe or publish.
func (c *MqttConnection) getRawConnection() *paho.Client {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	return c.client
}

// To notify the status to all handlers.
func (c *MqttConnection) notifyStatus(status Status) {
	c.handlersMutex.RLock()
	handlers := maps.Clone(c.handlers)
	c.handlersMutex.RUnlock()

	for id, handler := range handlers {
		go handler.OnStatus(id, c, status)
	}
}

// The event loop to manage and monitor the connection instance.
func (c *MqttConnection) eventLoop(stop <-chan struct{}, done chan<- struct{},
	session *state.State) {
	defer close(done)

	// The first connection starts a new session because the local session state is empty.
	cleanStart := true
	for {
		client, netConn, connack, err := c.dial(stop, session, cleanStart)
		if err != nil {
			if notClosing(c.status.get()) {
				c.errors.send(err)
			}
			if !c.status.setIf(Disconnected, notClosing) {
				return
			} else if !sleepOrStop(c.opts.reconnect, stop) {
				return
			} else if !c.status.setIf(Connecting, notClosing) {
				return
			}
			continue
		}
		if session != nil {
			cleanStart = false
		}

		maxOutgoingSize := c.opts.maxPacketSize
		if connack.Properties != nil && connack.Properties.MaximumPacketSize != nil &&
			*connack.Properties.MaximumPacketSize < maxOutgoingSize {
			maxOutgoingSize = *connack.Properties.MaximumPacketSize
		}

		// Keep the client before notifying the status for queues to subscribe topics.
		c.mutex.Lock()
		select {
		case <-stop:
			c.mutex.Unlock()
			_ = client.Disconnect(&paho.Disconnect{ReasonCode: 0})
			return
		default:
		}
		c.client = client
		c.netConn = netConn
		c.maxOutgoingSize = maxOutgoingSize
		c.mutex.Unlock()
		if !c.status.setIf(Connected, notClosing) {
			return
		}
		c.notifyStatus(Connected)

		select {
		case <-stop:
			return
		case <-client.Done():
		}

		if !c.status.setIf(Disconnected, notClosing) {
			return
		}
		c.mutex.Lock()
		if c.client == client {
			c.client = nil
			c.netConn = nil
		}
		c.mutex.Unlock()
		c.notifyStatus(Disconnected)

		if !sleepOrStop(c.opts.reconnect, stop) {
			return
		} else if !c.status.setIf(Connecting, notClosing) {
			return
		}
		c.notifyStatus(Connecting)
	}
}

// To dial the network connection and connect to the broker.
func (c *MqttConnection) dial(stop <-chan struct{}, session *state.State,
	cleanStart bool) (*paho.Client, net.Conn, *paho.Connack, error) {
	ctx, cancel := context.WithTimeout(context.Background(), c.opts.connectTimeout)
	defer cancel()
	go func() {
		select {
		case <-stop:
			cancel()
		case <-ctx.Done():
		}
	}()

	addr := net.JoinHostPort(c.opts.uri.host, strconv.Itoa(c.opts.uri.port))
	var netConn net.Conn
	var err error
	if c.opts.uri.tls {
		dialer := tls.Dialer{Config: c.opts.tlsConfig}
		netConn, err = dialer.DialContext(ctx, "tcp", addr)
	} else {
		dialer := net.Dialer{}
		netConn, err = dialer.DialContext(ctx, "tcp", addr)
	}
	if err != nil {
		return nil, nil, nil, mqttConnectError(ctx, err)
	}

	config := paho.ClientConfig{
		ClientID:          c.opts.clientID,
		Conn:              packets.NewThreadSafeConn(netConn),
		OnPublishReceived: []func(paho.PublishReceived) (bool, error){c.onPublishReceived},
		OnClientError: func(err error) {
			if notClosing(c.status.get()) {
				c.errors.send(err)
			}
		},
		OnServerDisconnect: func(d *paho.Disconnect) {
			if notClosing(c.status.get()) {
				c.errors.send(fmt.Errorf("disconnected by the broker with reason code 0x%02X",
					d.ReasonCode))
			}
		},
		EnableManualAcknowledgment: true,
		SendAcksInterval:           mqttSendAcksInterval,
		PacketTimeout:              mqttPacketTimeout,
	}
	if session != nil {
		config.Session = session
	}
	client := paho.NewClient(config)

	maxPacketSize := c.opts.maxPacketSize
	connect := &paho.Connect{
		ClientID:   c.opts.clientID,
		CleanStart: cleanStart,
		KeepAlive:  mqttKeepAlive,
		Properties: &paho.ConnectProperties{MaximumPacketSize: &maxPacketSize},
	}
	if c.opts.uri.username != "" {
		connect.UsernameFlag = true
		connect.Username = c.opts.uri.username
	}
	if c.opts.uri.password != "" {
		connect.PasswordFlag = true
		connect.Password = []byte(c.opts.uri.password)
	}
	if c.opts.receiveMaximum > 0 {
		receiveMaximum := c.opts.receiveMaximum
		connect.Properties.ReceiveMaximum = &receiveMaximum
	}
	if session != nil {
		expiry := uint32(mqttPersistentExpiry)
		connect.Properties.SessionExpiryInterval = &expiry
	}
	connack, err := client.Connect(ctx, connect)
	if err != nil {
		_ = netConn.Close()
		return nil, nil, nil, mqttConnectError(ctx, err)
	}
	return client, netConn, connack, nil
}

// The callback for incoming Publish packets.
func (c *MqttConnection) onPublishReceived(pr paho.PublishReceived) (bool, error) {
	c.packetHandlersMutex.RLock()
	handler := c.packetHandlers[pr.Packet.Topic]
	c.packetHandlersMutex.RUnlock()

	if handler == nil {
		// Acknowledge to drop the message, or the broker stops sending messages after reaching the
		// receive maximum.
		_ = pr.Client.Ack(pr.Packet)
		return true, nil
	}
	handler.onPublish(pr.Client, pr.Packet)
	return true, nil
}

// To map the error of connecting to `ConnectTimeout` if the timeout occurs.
func mqttConnectError(ctx context.Context, err error) error {
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return ConnectTimeout
	}
	return err
}

// To check if the client has been shut down.
func mqttClientDone(client *paho.Client) bool {
	select {
	case <-client.Done():
		return true
	default:
		return false
	}
}

// To parse the MQTT URI.
func mqttParseURI(uri string) (mqttURI, error) {
	u, err := parseURL(uri)
	if err != nil {
		return mqttURI{}, err
	}
	port, ok := mqttSchemePorts[u.Scheme]
	if !ok {
		return mqttURI{}, fmt.Errorf("invalid MQTT scheme: %s", u.Scheme)
	}
	host := u.Hostname()
	if host == "" {
		host = "localhost"
	}
	if p := u.Port(); p != "" {
		port, err = strconv.Atoi(p)
		if err != nil || port <= 0 || port > math.MaxUint16 {
			return mqttURI{}, fmt.Errorf("invalid port: %s", p)
		}
	}
	password, _ := u.User.Password()
	return mqttURI{
		tls:      u.Scheme == "mqtts",
		host:     host,
		port:     port,
		username: u.User.Username(),
		password: password,
	}, nil
}

// To validate the client identifier.
func mqttClientIDValidate(name string) bool {
	match, _ := mqttClientIDRegex.MatchString(name)
	return match
}
