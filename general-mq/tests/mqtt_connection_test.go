package tests

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"time"

	. "github.com/onsi/ginkgo"
	. "github.com/onsi/gomega"

	gmq "github.com/woofdogtw/sylvia-iot-go/general-mq"
)

// Test default options.
func mqttNewConnDefault() {
	conn, err := gmq.NewMqttConnection(gmq.MqttConnectionOptions{})
	Expect(err).ShouldNot(HaveOccurred())
	Expect(conn).ShouldNot(BeNil())
}

// Test options with wrong values.
func mqttNewConnWrongOpts() {
	_, err := gmq.NewMqttConnection(gmq.MqttConnectionOptions{
		URI: "mqt://localhost",
	})
	Expect(err).Should(HaveOccurred())

	_, err = gmq.NewMqttConnection(gmq.MqttConnectionOptions{
		URI: "\\@::/localhost",
	})
	Expect(err).Should(HaveOccurred())

	_, err = gmq.NewMqttConnection(gmq.MqttConnectionOptions{
		ClientID: "A@",
	})
	Expect(err).Should(HaveOccurred())
}

// Test connection properties after `NewMqttConnection()`.
func mqttConnProperties() {
	conn, err := gmq.NewMqttConnection(gmq.MqttConnectionOptions{})
	Expect(err).ShouldNot(HaveOccurred())
	Expect(conn).ShouldNot(BeNil())
	Expect(conn.Status()).Should(Equal(gmq.Closed))
}

// Test `Connect()` without handlers.
func mqttConnConnectNoHandler() {
	conn, err := gmq.NewMqttConnection(gmq.MqttConnectionOptions{})
	Expect(err).ShouldNot(HaveOccurred())
	Expect(conn).ShouldNot(BeNil())
	testConns = append(testConns, conn)

	err = conn.Connect()
	Expect(err).ShouldNot(HaveOccurred())
	waitConnConnected(conn)
}

// Test `Connect()` with a handler.
func mqttConnConnectWithHandler() {
	conn, err := gmq.NewMqttConnection(gmq.MqttConnectionOptions{})
	Expect(err).ShouldNot(HaveOccurred())
	Expect(conn).ShouldNot(BeNil())
	testConns = append(testConns, conn)

	handler := testConnConnectHandler{}
	_ = conn.AddHandler(&handler)

	err = conn.Connect()
	Expect(err).ShouldNot(HaveOccurred())

	for retry := retry10Ms; retry > 0; retry-- {
		time.Sleep(10 * time.Millisecond)
		if handler.recvConnected.Load() {
			break
		}
	}
	Expect(handler.recvConnected.Load()).Should(BeTrue())
}

// Test `Connect()` for a conneted connection.
func mqttConnConnectAfterConnect() {
	conn, err := gmq.NewMqttConnection(gmq.MqttConnectionOptions{})
	Expect(err).ShouldNot(HaveOccurred())
	Expect(conn).ShouldNot(BeNil())
	testConns = append(testConns, conn)

	err = conn.Connect()
	Expect(err).ShouldNot(HaveOccurred())
	err = conn.Connect()
	Expect(err).ShouldNot(HaveOccurred())
}

// Test remove handlers.
func mqttConnRemoveHandler() {
	conn, err := gmq.NewMqttConnection(gmq.MqttConnectionOptions{})
	Expect(err).ShouldNot(HaveOccurred())
	Expect(conn).ShouldNot(BeNil())
	testConns = append(testConns, conn)

	handler := testConnRemoveHandler{}
	_ = conn.AddHandler(&handler)
	id := conn.AddHandler(&handler)
	conn.RemoveHandler(id)

	err = conn.Connect()
	Expect(err).ShouldNot(HaveOccurred())

	time.Sleep(1 * time.Second)
	Expect(handler.connectedCount.Load()).Should(Equal(int32(1)))
}

// Test `Close()`.
func mqttConnClose() {
	conn, err := gmq.NewMqttConnection(gmq.MqttConnectionOptions{})
	Expect(err).ShouldNot(HaveOccurred())
	Expect(conn).ShouldNot(BeNil())
	testConns = append(testConns, conn)

	handler := testConnCloseHandler{}
	_ = conn.AddHandler(&handler)

	err = conn.Connect()
	Expect(err).ShouldNot(HaveOccurred())
	waitConnConnected(conn)

	err = conn.Close()
	Expect(err).ShouldNot(HaveOccurred())

	for retry := retry10Ms; retry > 0; retry-- {
		time.Sleep(10 * time.Millisecond)
		if handler.recvClosed.Load() {
			break
		}
	}
	Expect(handler.recvClosed.Load()).Should(BeTrue())
}

// Test `Close()` for a closed connection.
func mqttConnCloseAfterClose() {
	conn, err := gmq.NewMqttConnection(gmq.MqttConnectionOptions{})
	Expect(err).ShouldNot(HaveOccurred())
	Expect(conn).ShouldNot(BeNil())
	testConns = append(testConns, conn)

	err = conn.Connect()
	Expect(err).ShouldNot(HaveOccurred())
	waitConnConnected(conn)

	err = conn.Close()
	Expect(err).ShouldNot(HaveOccurred())
	Expect(conn.Status()).Should(Equal(gmq.Closed))
	err = conn.Close()
	Expect(err).ShouldNot(HaveOccurred())
	Expect(conn.Status()).Should(Equal(gmq.Closed))
}

// Test zero options use default values.
func mqttNewConnZero() {
	conn, err := gmq.NewMqttConnection(gmq.MqttConnectionOptions{
		URI:              "mqtt://localhost",
		ConnectTimeoutMS: 0,
		ReconnectMS:      0,
		MaxPacketSize:    0,
		ReceiveMaximum:   0,
	})
	Expect(err).ShouldNot(HaveOccurred())
	Expect(conn).ShouldNot(BeNil())
}

// Test wrong URIs do not expose passwords.
func mqttNewConnWrongURI() {
	uris := []string{
		"mqtt:localhost",
		"mqtt://user:secret@local host",
		"mqtt://user:secret@localhost:port",
		"mqtt://user:secret@localhost:65536",
	}
	for _, uri := range uris {
		_, err := gmq.NewMqttConnection(gmq.MqttConnectionOptions{URI: uri})
		Expect(err).Should(HaveOccurred(), uri)
		Expect(err.Error()).ShouldNot(ContainSubstring("secret"), uri)
	}
}

// Test `Connect()` with the connection timeout.
func mqttConnConnectTimeout() {
	server := startTestServer("127.0.0.1:0", true)
	defer server.stop()

	conn, err := gmq.NewMqttConnection(gmq.MqttConnectionOptions{
		URI:              fmt.Sprintf("mqtt://127.0.0.1:%d", server.port()),
		ConnectTimeoutMS: 1000,
		ReconnectMS:      1000,
	})
	Expect(err).ShouldNot(HaveOccurred())
	testConns = append(testConns, conn)
	errs, unsub := conn.SubscribeErrors()
	defer unsub()
	Expect(conn.Connect()).ShouldNot(HaveOccurred())

	// Connections should be accepted at about 0s and 2s (1s timeout + 1s reconnect).
	time.Sleep(3500 * time.Millisecond)
	Expect(len(server.acceptTimes())).Should(BeNumerically(">=", 2))
	select {
	case err := <-errs:
		Expect(errors.Is(err, gmq.ConnectTimeout)).Should(BeTrue(), err.Error())
	default:
		Fail("should receive the timeout error")
	}
}

// Test `Connect()` with the reconnect interval.
func mqttConnConnectReconnect() {
	server := startTestServer("127.0.0.1:0", false)
	defer server.stop()

	conn, err := gmq.NewMqttConnection(gmq.MqttConnectionOptions{
		URI:              fmt.Sprintf("mqtt://127.0.0.1:%d", server.port()),
		ConnectTimeoutMS: 1000,
		ReconnectMS:      2000,
	})
	Expect(err).ShouldNot(HaveOccurred())
	testConns = append(testConns, conn)
	Expect(conn.Connect()).ShouldNot(HaveOccurred())

	// Connections should be accepted at about 0s, 2s and 4s.
	time.Sleep(4500 * time.Millisecond)
	times := server.acceptTimes()
	Expect(len(times)).Should(BeNumerically(">=", 2))
	for i := 1; i < len(times); i++ {
		interval := times[i].Sub(times[i-1])
		Expect(interval).Should(BeNumerically(">=", 1950*time.Millisecond))
		Expect(interval).Should(BeNumerically("<", 3000*time.Millisecond))
	}
}

// Test `Connect()` with an IPv6 address.
func mqttConnConnectIPv6() {
	server := startTestServer("[::1]:0", false)
	defer server.stop()

	conn, err := gmq.NewMqttConnection(gmq.MqttConnectionOptions{
		URI: fmt.Sprintf("mqtt://[::1]:%d", server.port()),
	})
	Expect(err).ShouldNot(HaveOccurred())
	testConns = append(testConns, conn)
	Expect(conn.Connect()).ShouldNot(HaveOccurred())

	for retry := retry10Ms; retry > 0; retry-- {
		time.Sleep(10 * time.Millisecond)
		if len(server.acceptTimes()) > 0 {
			break
		}
	}
	Expect(len(server.acceptTimes())).Should(BeNumerically(">", 0))
}

// Test `Connect()` with TLS configurations.
func mqttConnConnectTLS() {
	// The test certificate does not contain 127.0.0.2.
	cases := []struct {
		uri       string
		tls       *tls.Config
		connected bool
	}{
		{"mqtts://localhost", nil, false},
		{"mqtts://localhost", tlsCAConfig(), true},
		{"mqtts://127.0.0.2", tlsCAConfig(), false},
		{"mqtts://127.0.0.2", tlsInsecureConfig(), true},
		{"mqtts://[::1]", tlsCAConfig(), true},
	}
	for i, c := range cases {
		conn, err := gmq.NewMqttConnection(gmq.MqttConnectionOptions{
			URI:       c.uri,
			TLSConfig: c.tls,
		})
		Expect(err).ShouldNot(HaveOccurred())
		testConns = append(testConns, conn)
		// Errors such as the certificate verification return immediately.
		err = conn.ConnectAsync(context.Background(), 3*time.Second)
		if c.connected {
			Expect(err).ShouldNot(HaveOccurred(), fmt.Sprintf("case %d", i))
		} else {
			Expect(err).Should(HaveOccurred(), fmt.Sprintf("case %d", i))
			Expect(errors.Is(err, gmq.ConnectTimeout)).Should(BeFalse(), fmt.Sprintf("case %d", i))
		}
	}
}

// Test `ConnectAsync()`.
func mqttConnConnectAsync() {
	conn, err := gmq.NewMqttConnection(gmq.MqttConnectionOptions{})
	Expect(err).ShouldNot(HaveOccurred())
	testConns = append(testConns, conn)

	err = conn.ConnectAsync(context.Background(), 3*time.Second)
	Expect(err).ShouldNot(HaveOccurred())
	Expect(conn.Status()).Should(Equal(gmq.Connected))
	// Return immediately for the connected connection.
	err = conn.ConnectAsync(context.Background(), 0)
	Expect(err).ShouldNot(HaveOccurred())
}

// Test `ConnectAsync()` with errors, the timeout and the context.
func mqttConnConnectAsyncError() {
	refused, err := gmq.NewMqttConnection(gmq.MqttConnectionOptions{URI: "mqtt://localhost:1"})
	Expect(err).ShouldNot(HaveOccurred())
	testConns = append(testConns, refused)

	// The refused connection returns the first error instead of the timeout.
	start := time.Now()
	err = refused.ConnectAsync(context.Background(), 10*time.Second)
	Expect(err).Should(HaveOccurred())
	Expect(errors.Is(err, gmq.ConnectTimeout)).Should(BeFalse())
	Expect(time.Since(start)).Should(BeNumerically("<", 5*time.Second))

	// The broker rejects the wrong password.
	rejected, err := gmq.NewMqttConnection(gmq.MqttConnectionOptions{
		URI: "mqtt://user:wrong@localhost",
	})
	Expect(err).ShouldNot(HaveOccurred())
	testConns = append(testConns, rejected)
	err = rejected.ConnectAsync(context.Background(), 3*time.Second)
	if err != nil {
		Expect(errors.Is(err, gmq.ConnectTimeout)).Should(BeFalse())
	}

	conn, err := gmq.NewMqttConnection(gmq.MqttConnectionOptions{})
	Expect(err).ShouldNot(HaveOccurred())
	testConns = append(testConns, conn)
	err = conn.ConnectAsync(context.Background(), time.Nanosecond)
	Expect(errors.Is(err, gmq.ConnectTimeout)).Should(BeTrue())

	conn, err = gmq.NewMqttConnection(gmq.MqttConnectionOptions{})
	Expect(err).ShouldNot(HaveOccurred())
	testConns = append(testConns, conn)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err = conn.ConnectAsync(ctx, 3*time.Second)
	Expect(errors.Is(err, context.Canceled)).Should(BeTrue())
}

// Test `SubscribeStatus()` of the connection.
func mqttConnSubscribeStatus() {
	conn, err := gmq.NewMqttConnection(gmq.MqttConnectionOptions{})
	Expect(err).ShouldNot(HaveOccurred())
	testConns = append(testConns, conn)

	ch, unsub := conn.SubscribeStatus()
	Expect(<-ch).Should(Equal(gmq.Closed))
	Expect(conn.Connect()).ShouldNot(HaveOccurred())
	Expect(waitStatusChannel(ch, 3*time.Second, func(s gmq.Status) bool {
		return s == gmq.Connected
	})).ShouldNot(HaveOccurred())
	Expect(conn.Close()).ShouldNot(HaveOccurred())
	Expect(<-ch).Should(Equal(gmq.Closed))
	unsub()
	_, ok := <-ch
	Expect(ok).Should(BeFalse())
}
