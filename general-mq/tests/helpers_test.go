package tests

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	. "github.com/onsi/gomega"

	gmq "github.com/woofdogtw/sylvia-iot-go/general-mq"
)

// Records errors of queues.
type testQueueErrorHandler struct {
	mutex  sync.Mutex
	errors []string
}

// Holds messages without acknowledging them.
type testQueueHoldMsgHandler struct {
	mutex    sync.Mutex
	messages []gmq.Message
}

// Records payloads, content types and headers of messages and acknowledges them.
type testQueueContentHandler struct {
	mutex    sync.Mutex
	messages []testRecvContent
}

// The received content.
type testRecvContent struct {
	payload     string
	contentType string
	headers     []gmq.MsgHeader
}

// A TCP server that accepts connections.
type testServer struct {
	listener net.Listener
	mutex    sync.Mutex
	times    []time.Time
	conns    []net.Conn
}

// Records statuses of connections.
type testConnStatusHandler struct {
	mutex    sync.Mutex
	statuses []gmq.Status
}

// The directory of the test certificates.
const certDir = "../../.github/workflows/files/certs"

// RabbitMQ management API.
const rabbitmqAPI = "http://guest:guest@localhost:15672/api"

var _ gmq.QueueEventHandler = (*testQueueErrorHandler)(nil)
var _ gmq.QueueMessageHandler = (*testQueueHoldMsgHandler)(nil)
var _ gmq.QueueMessageHandler = (*testQueueContentHandler)(nil)

func (h *testQueueErrorHandler) OnStatus(queue gmq.GmqQueue, status gmq.Status) {}

func (h *testQueueErrorHandler) OnError(queue gmq.GmqQueue, err error) {
	h.mutex.Lock()
	h.errors = append(h.errors, queue.Name()+": "+err.Error())
	h.mutex.Unlock()
}

func (h *testQueueErrorHandler) OnMessage(queue gmq.GmqQueue, msg gmq.Message) {
	_ = msg.Ack()
}

// To get a copy of errors.
func (h *testQueueErrorHandler) getErrors() []string {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	return slices.Clone(h.errors)
}

func (h *testQueueHoldMsgHandler) OnMessage(queue gmq.GmqQueue, msg gmq.Message) {
	h.mutex.Lock()
	h.messages = append(h.messages, msg)
	h.mutex.Unlock()
}

// To take the held messages.
func (h *testQueueHoldMsgHandler) take() []gmq.Message {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	messages := h.messages
	h.messages = nil
	return messages
}

func (h *testQueueContentHandler) OnMessage(queue gmq.GmqQueue, msg gmq.Message) {
	h.mutex.Lock()
	h.messages = append(h.messages, testRecvContent{
		payload:     string(msg.Payload()),
		contentType: msg.ContentType(),
		headers:     msg.Headers(),
	})
	h.mutex.Unlock()
	_ = msg.Ack()
}

// To get a copy of received contents sorted by payloads.
func (h *testQueueContentHandler) contents() []testRecvContent {
	h.mutex.Lock()
	contents := slices.Clone(h.messages)
	h.mutex.Unlock()
	slices.SortFunc(contents, func(a, b testRecvContent) int {
		return strings.Compare(a.payload, b.payload)
	})
	return contents
}

// The port of the server.
func (s *testServer) port() int {
	return s.listener.Addr().(*net.TCPAddr).Port
}

// To get the accepted times.
func (s *testServer) acceptTimes() []time.Time {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return slices.Clone(s.times)
}

// To stop the server and close all connections.
func (s *testServer) stop() {
	_ = s.listener.Close()
	s.mutex.Lock()
	defer s.mutex.Unlock()
	for _, conn := range s.conns {
		_ = conn.Close()
	}
}

func (h *testConnStatusHandler) OnStatus(handlerID string, conn gmq.GmqConnection,
	status gmq.Status) {
	h.mutex.Lock()
	h.statuses = append(h.statuses, status)
	h.mutex.Unlock()
}

func (h *testConnStatusHandler) OnError(handlerID string, conn gmq.GmqConnection, err error) {}

// To check if the status is received.
func (h *testConnStatusHandler) has(status gmq.Status) bool {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	return slices.Contains(h.statuses, status)
}

// To start a TCP server. `hold` keeps accepted connections open, otherwise they are closed
// immediately.
func startTestServer(addr string, hold bool) *testServer {
	listener, err := net.Listen("tcp", addr)
	Expect(err).ShouldNot(HaveOccurred())
	s := &testServer{listener: listener}
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			s.mutex.Lock()
			s.times = append(s.times, time.Now())
			if hold {
				s.conns = append(s.conns, conn)
			} else {
				_ = conn.Close()
			}
			s.mutex.Unlock()
		}
	}()
	return s
}

// To create the TLS configuration that trusts the test CA only.
func tlsCAConfig() *tls.Config {
	pem, err := os.ReadFile(certDir + "/ca.crt")
	Expect(err).ShouldNot(HaveOccurred())
	pool := x509.NewCertPool()
	Expect(pool.AppendCertsFromPEM(pem)).Should(BeTrue())
	return &tls.Config{RootCAs: pool}
}

// To create the TLS configuration that skips server certificate verification.
func tlsInsecureConfig() *tls.Config {
	return &tls.Config{InsecureSkipVerify: true}
}

// To wait for the status of the queue with the timeout.
func waitQueueStatus(q gmq.GmqQueue, timeout time.Duration, cond func(gmq.Status) bool) error {
	ch, unsub := q.SubscribeStatus()
	defer unsub()
	return waitStatusChannel(ch, timeout, cond)
}

// To wait for the status of the connection with the timeout.
func waitConnStatus(c gmq.GmqConnection, timeout time.Duration, cond func(gmq.Status) bool) error {
	ch, unsub := c.SubscribeStatus()
	defer unsub()
	return waitStatusChannel(ch, timeout, cond)
}

// To wait for the status from the channel with the timeout.
func waitStatusChannel(ch <-chan gmq.Status, timeout time.Duration,
	cond func(gmq.Status) bool) error {
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		select {
		case s := <-ch:
			if cond(s) {
				return nil
			}
		case <-timer.C:
			return errors.New("wait status timeout")
		}
	}
}

// To connect the connection and wait for connected in 3 seconds.
func connectWait(c gmq.GmqConnection) {
	Expect(c.ConnectAsync(context.Background(), 3*time.Second)).ShouldNot(HaveOccurred())
}

// To connect the queue and wait for connected in 3 seconds.
func connectQueueWait(q gmq.GmqQueue) {
	Expect(q.ConnectAsync(context.Background(), 3*time.Second)).ShouldNot(HaveOccurred())
}

// To create or replace a RabbitMQ resource (`queues` or `exchanges`).
func putRabbitmqRsc(kind, name, body string) {
	uri := fmt.Sprintf("%s/%s/%%2f/%s", rabbitmqAPI, kind, url.PathEscape(name))
	req, err := http.NewRequest(http.MethodPut, uri, bytes.NewBufferString(body))
	Expect(err).ShouldNot(HaveOccurred())
	req.Header.Set("Content-Type", "application/json")
	res, err := http.DefaultClient.Do(req)
	Expect(err).ShouldNot(HaveOccurred())
	defer res.Body.Close()
	Expect(res.StatusCode).Should(BeNumerically("<", 300))
}

// To delete a RabbitMQ resource (`queues` or `exchanges`).
func deleteRabbitmqRsc(kind, name string) {
	uri := fmt.Sprintf("%s/%s/%%2f/%s", rabbitmqAPI, kind, url.PathEscape(name))
	req, err := http.NewRequest(http.MethodDelete, uri, nil)
	Expect(err).ShouldNot(HaveOccurred())
	res, err := http.DefaultClient.Do(req)
	Expect(err).ShouldNot(HaveOccurred())
	defer res.Body.Close()
}

// To get names of current RabbitMQ connections.
func rabbitmqConnectionNames() []string {
	res, err := http.Get(rabbitmqAPI + "/connections")
	Expect(err).ShouldNot(HaveOccurred())
	body, err := io.ReadAll(res.Body)
	res.Body.Close()
	Expect(err).ShouldNot(HaveOccurred())
	var conns []struct {
		Name string `json:"name"`
	}
	Expect(json.Unmarshal(body, &conns)).ShouldNot(HaveOccurred())
	names := make([]string, 0, len(conns))
	for _, conn := range conns {
		names = append(names, conn.Name)
	}
	return names
}

// To close RabbitMQ connections that are not in `existing` by the broker. Other clients (such as
// sylvia-iot-core) may connect to the same broker, so connections of other clients are kept. The
// management API lists new connections after the statistics are updated, so wait for them.
func closeRabbitmqConnections(existing []string) {
	var names []string
	for retry := 100; retry > 0 && len(names) == 0; retry-- {
		time.Sleep(100 * time.Millisecond)
		for _, name := range rabbitmqConnectionNames() {
			if !slices.Contains(existing, name) {
				names = append(names, name)
			}
		}
	}
	Expect(names).ShouldNot(BeEmpty())
	for _, name := range names {
		uri := fmt.Sprintf("%s/connections/%s", rabbitmqAPI, url.PathEscape(name))
		req, err := http.NewRequest(http.MethodDelete, uri, nil)
		Expect(err).ShouldNot(HaveOccurred())
		res, err := http.DefaultClient.Do(req)
		Expect(err).ShouldNot(HaveOccurred())
		res.Body.Close()
	}
}

// To kick the MQTT client by the EMQX management API.
func kickEmqxClient(clientID string) {
	res, err := http.Post("http://localhost:18083/api/v5/login", "application/json",
		bytes.NewBufferString(`{"username":"admin","password":"public"}`))
	Expect(err).ShouldNot(HaveOccurred())
	body, err := io.ReadAll(res.Body)
	res.Body.Close()
	Expect(err).ShouldNot(HaveOccurred())
	var login struct {
		Token string `json:"token"`
	}
	Expect(json.Unmarshal(body, &login)).ShouldNot(HaveOccurred())

	uri := "http://localhost:18083/api/v5/clients/" + url.PathEscape(clientID)
	req, err := http.NewRequest(http.MethodDelete, uri, nil)
	Expect(err).ShouldNot(HaveOccurred())
	req.Header.Set("Authorization", "Bearer "+login.Token)
	res, err = http.DefaultClient.Do(req)
	Expect(err).ShouldNot(HaveOccurred())
	res.Body.Close()
	Expect(res.StatusCode).Should(Equal(http.StatusNoContent))
}
