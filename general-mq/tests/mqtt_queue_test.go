package tests

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	randomString "github.com/delphinus/random-string"
	. "github.com/onsi/gomega"

	gmq "github.com/woofdogtw/sylvia-iot-go/general-mq"
)

type mqttQueueResources struct {
	conn   []*gmq.MqttConnection
	queues []*gmq.MqttQueue
}

// Test default options.
func mqttNewQueueDefault() {
	conn, err := gmq.NewMqttConnection(gmq.MqttConnectionOptions{})
	Expect(err).ShouldNot(HaveOccurred())
	Expect(conn).ShouldNot(BeNil())

	opts := gmq.MqttQueueOptions{
		Name: "name",
	}
	queue, err := gmq.NewMqttQueue(opts, conn)
	Expect(err).ShouldNot(HaveOccurred())
	Expect(queue).ShouldNot(BeNil())
}

// Test options with wrong values.
func mqttNewQueueWrongOpts() {
	conn, err := gmq.NewMqttConnection(gmq.MqttConnectionOptions{})
	Expect(err).ShouldNot(HaveOccurred())

	opts := gmq.MqttQueueOptions{}
	_, err = gmq.NewMqttQueue(opts, nil)
	Expect(err).Should(HaveOccurred())

	opts = gmq.MqttQueueOptions{}
	_, err = gmq.NewMqttQueue(opts, conn)
	Expect(err).Should(HaveOccurred())

	opts = gmq.MqttQueueOptions{
		Name: "A@",
	}
	_, err = gmq.NewMqttQueue(opts, conn)
	Expect(err).Should(HaveOccurred())
}

// Test queue properties after `NewMqttQueue()`.
func mqttQueueProperties() {
	conn, err := gmq.NewMqttConnection(gmq.MqttConnectionOptions{})
	Expect(err).ShouldNot(HaveOccurred())
	Expect(conn).ShouldNot(BeNil())

	opts := gmq.MqttQueueOptions{
		Name: "name-send",
	}
	queue, err := gmq.NewMqttQueue(opts, conn)
	Expect(err).ShouldNot(HaveOccurred())
	Expect(queue).ShouldNot(BeNil())
	Expect(queue.Name()).Should(Equal(opts.Name))
	Expect(queue.IsRecv()).Should(BeFalse())
	Expect(queue.Status()).Should(Equal(gmq.Closed))

	opts = gmq.MqttQueueOptions{
		Name:   "name-recv",
		IsRecv: true,
	}
	queue, err = gmq.NewMqttQueue(opts, conn)
	Expect(err).ShouldNot(HaveOccurred())
	Expect(queue).ShouldNot(BeNil())
	Expect(queue.Name()).Should(Equal(opts.Name))
	Expect(queue.IsRecv()).Should(BeTrue())
	Expect(queue.Status()).Should(Equal(gmq.Closed))
}

// Test `Connect()` without handlers.
func mqttQueueConnectNoHandler() {
	conn, err := gmq.NewMqttConnection(gmq.MqttConnectionOptions{})
	Expect(err).ShouldNot(HaveOccurred())
	Expect(conn).ShouldNot(BeNil())
	testConns = append(testConns, conn)
	opts := gmq.MqttQueueOptions{
		Name:   "name",
		IsRecv: true,
	}
	queue, err := gmq.NewMqttQueue(opts, conn)
	Expect(err).ShouldNot(HaveOccurred())
	Expect(queue).ShouldNot(BeNil())
	testQueues = append(testQueues, queue)
	queue.SetMsgHandler(&testQueueConnectHandler{})

	err = conn.Connect()
	Expect(err).ShouldNot(HaveOccurred())
	err = queue.Connect()
	Expect(err).ShouldNot(HaveOccurred())
	waitQueueConnected(queue)
}

// Test `Connect()` with a handler.
func mqttQueueConnectWithHandler() {
	resources := mqttQueueResources{}

	handler := testQueueConnectHandler{}
	err := createMqttConnRsc(&resources, &handler, &handler, true)
	Expect(err).ShouldNot(HaveOccurred())

	for _, queue := range resources.queues {
		waitQueueConnected(queue)
	}

	connected := false
	for retry := retry10Ms; retry > 0; retry-- {
		time.Sleep(10 * time.Millisecond)
		if handler.recvConnected.Load() && handler.recvQueueName.Load() == "name" {
			connected = true
			break
		}
	}
	Expect(connected).Should(BeTrue(), "queue not connected")
}

// Test `Connect()` for a conneted queue.
func mqttQueueConnectAfterConnect() {
	conn, err := gmq.NewMqttConnection(gmq.MqttConnectionOptions{})
	Expect(err).ShouldNot(HaveOccurred())
	Expect(conn).ShouldNot(BeNil())
	testConns = append(testConns, conn)
	opts := gmq.MqttQueueOptions{
		Name:   "name",
		IsRecv: true,
	}
	queue, err := gmq.NewMqttQueue(opts, conn)
	Expect(err).ShouldNot(HaveOccurred())
	Expect(queue).ShouldNot(BeNil())
	testQueues = append(testQueues, queue)
	queue.SetMsgHandler(&testQueueConnectHandler{})

	err = queue.Connect()
	Expect(err).ShouldNot(HaveOccurred())
	err = queue.Connect()
	Expect(err).ShouldNot(HaveOccurred())
}

// Test remove the handler.
func mqttQueueClearHandler() {
	resources := mqttQueueResources{}

	handler := testQueueRemoveHandler{}
	err := createMqttConnRsc(&resources, &handler, &handler, true)
	Expect(err).ShouldNot(HaveOccurred())

	Expect(len(resources.conn) > 0).Should(BeTrue())
	conn := resources.conn[0]
	Expect(len(resources.queues) > 0).Should(BeTrue())
	queue := resources.queues[0]
	queue.SetHandler(nil)

	err = conn.Connect()
	Expect(err).ShouldNot(HaveOccurred())
	err = queue.Connect()
	Expect(err).ShouldNot(HaveOccurred())

	time.Sleep(1 * time.Second)
	Expect(handler.connectedCount.Load()).Should(Equal(int32(0)))
}

// Test `Close()`.
func mqttQueueClose() {
	resources := mqttQueueResources{}

	handler := testQueueCloseHandler{}
	err := createMqttConnRsc(&resources, &handler, &handler, true)
	Expect(err).ShouldNot(HaveOccurred())

	for _, queue := range resources.queues {
		waitQueueConnected(queue)
	}

	Expect(len(resources.queues) > 0).Should(BeTrue())
	queue := resources.queues[0]

	err = queue.Close()
	Expect(err).ShouldNot(HaveOccurred())

	closed := false
	for retry := retry10Ms; retry > 0; retry-- {
		time.Sleep(10 * time.Millisecond)
		if handler.recvClosed.Load() && handler.recvQueueName.Load() == "name" {
			closed = true
			break
		}
	}
	Expect(closed).Should(BeTrue(), "queue not closed")
}

// Test `close()` for a closed queue.
func mqttQueueCloseAfterClose() {
	resources := mqttQueueResources{}

	handler := testQueueCloseHandler{}
	err := createMqttConnRsc(&resources, &handler, &handler, true)
	Expect(err).ShouldNot(HaveOccurred())

	for _, queue := range resources.queues {
		waitQueueConnected(queue)
	}

	Expect(len(resources.queues) > 0).Should(BeTrue())
	queue := resources.queues[0]

	err = queue.Close()
	Expect(err).ShouldNot(HaveOccurred())
	Expect(queue.Status()).Should(Equal(gmq.Closed))
	err = queue.Close()
	Expect(err).ShouldNot(HaveOccurred())
	Expect(queue.Status()).Should(Equal(gmq.Closed))
}

// Test send with an invalid queue.
func mqttQueueSendError() {
	conn, err := gmq.NewMqttConnection(gmq.MqttConnectionOptions{})
	Expect(err).ShouldNot(HaveOccurred())
	Expect(conn).ShouldNot(BeNil())

	opts := gmq.MqttQueueOptions{
		Name:   "name",
		IsRecv: true,
	}
	queue, err := gmq.NewMqttQueue(opts, conn)
	Expect(err).ShouldNot(HaveOccurred())
	Expect(queue).ShouldNot(BeNil())

	err = queue.Connect()
	Expect(err).Should(HaveOccurred())

	err = queue.SetMsgHandler(nil)
	Expect(err).Should(HaveOccurred())

	err = queue.SendMsg(context.Background(), []byte(""), gmq.MsgProps{})
	Expect(err).Should(HaveOccurred())

	opts = gmq.MqttQueueOptions{
		Name:   "name",
		IsRecv: false,
	}
	queue, err = gmq.NewMqttQueue(opts, conn)
	Expect(err).ShouldNot(HaveOccurred())
	Expect(queue).ShouldNot(BeNil())

	err = queue.SendMsg(context.Background(), []byte(""), gmq.MsgProps{})
	Expect(err).Should(HaveOccurred())
}

// Test reconnect by closing/connecting the associated connection.
func mqttScenarioReconnect() {
	resources := mqttQueueResources{}

	handler := testQueueReconnectHandler{}
	err := createMqttConnRsc(&resources, &handler, &handler, true)
	Expect(err).ShouldNot(HaveOccurred())

	for _, queue := range resources.queues {
		waitQueueConnected(queue)
	}

	Expect(len(resources.conn) > 0).Should(BeTrue())
	conn := resources.conn[0]
	Expect(len(resources.queues) > 0).Should(BeTrue())
	queue := resources.queues[0]

	err = conn.Close()
	Expect(err).ShouldNot(HaveOccurred())
	recvConnecting := false
	for retry := 200; retry > 0; retry-- {
		time.Sleep(10 * time.Millisecond)
		if handler.recvConneting.Load() {
			recvConnecting = true
			break
		}
	}
	Expect(recvConnecting).Should(BeTrue())

	err = conn.Connect()
	Expect(err).ShouldNot(HaveOccurred())
	waitQueueConnected(queue)
}

// Send unicast data to one receiver.
func mqttScenarioDataUnicast1to1() {
	resources := mqttQueueResources{}

	opts := gmq.MqttQueueOptions{
		Name:         "name",
		SharedPrefix: "$share/general-mq/",
	}
	handlers, err := createMqttMsgRsc(&resources, opts, 1)
	Expect(err).ShouldNot(HaveOccurred())

	for _, queue := range resources.queues {
		waitQueueConnected(queue)
	}

	Expect(len(resources.queues) > 0).Should(BeTrue())
	sendQueue := resources.queues[0]
	Expect(len(handlers) > 0).Should(BeTrue())
	handler := handlers[0]

	dataset := []string{"1", "2"}
	for _, data := range dataset {
		dataBytes := []byte(data)
		go func() {
			err := sendQueue.SendMsg(context.Background(), dataBytes, gmq.MsgProps{})
			if err != nil {
				fmt.Printf("send error: %s\n", err)
			}
		}()
	}

	recvLen := 0
	retry := 150
	for ; retry > 0; retry-- {
		time.Sleep(10 * time.Millisecond)
		recvLen := len(handler.messages())
		if recvLen == 2 {
			break
		}
	}
	Expect(retry == 0).Should(BeFalse(), fmt.Sprintf("received %d/2 messages", recvLen))
	var msg1 string
	var msg2 string
	msg1, err = getMessage(handler.messages(), 0)
	Expect(err).ShouldNot(HaveOccurred())
	msg2, err = getMessage(handler.messages(), 1)
	Expect(err).ShouldNot(HaveOccurred())
	Expect(msg1 == msg2).ShouldNot(BeTrue(), "duplicate message")
}

// Send unicast data to 3 receivers.
func mqttScenarioDataUnicast1to3() {
	resources := mqttQueueResources{}

	opts := gmq.MqttQueueOptions{
		Name:         "name",
		SharedPrefix: "$share/general-mq/",
	}
	handlers, err := createMqttMsgRsc(&resources, opts, 3)
	Expect(err).ShouldNot(HaveOccurred())

	for _, queue := range resources.queues {
		waitQueueConnected(queue)
	}
	Expect(len(resources.queues) > 0).Should(BeTrue())
	sendQueue := resources.queues[0]
	Expect(len(handlers) >= 3).Should(BeTrue())
	handler1 := handlers[0]
	handler2 := handlers[1]
	handler3 := handlers[2]

	dataset := []string{"1", "2", "3", "4", "5", "6"}
	for _, data := range dataset {
		dataBytes := []byte(data)
		go func() {
			err := sendQueue.SendMsg(context.Background(), dataBytes, gmq.MsgProps{})
			if err != nil {
				fmt.Printf("send error: %s\n", err)
			}
		}()
	}

	recvLen := 0
	retry := 150
	for ; retry > 0; retry-- {
		time.Sleep(10 * time.Millisecond)
		recvLen := len(handler1.messages()) + len(handler2.messages()) +
			len(handler3.messages())
		if recvLen == 6 {
			break
		}
	}
	Expect(retry == 0).Should(BeFalse(), fmt.Sprintf("received %d/6 messages", recvLen))
	allMsg := []string{}
	for i := range handler1.messages() {
		str, err := getMessage(handler1.messages(), i)
		Expect(err).ShouldNot(HaveOccurred())
		Expect(allMsg).ShouldNot(ContainElement(str))
		allMsg = append(allMsg, str)
	}
	for i := range handler2.messages() {
		str, err := getMessage(handler2.messages(), i)
		Expect(err).ShouldNot(HaveOccurred())
		Expect(allMsg).ShouldNot(ContainElement(str))
		allMsg = append(allMsg, str)
	}
	for i := range handler3.messages() {
		str, err := getMessage(handler3.messages(), i)
		Expect(err).ShouldNot(HaveOccurred())
		Expect(allMsg).ShouldNot(ContainElement(str))
		allMsg = append(allMsg, str)
	}
}

// Send broadcast data to one receiver.
func mqttScenarioDataBroadcast1to1() {
	resources := mqttQueueResources{}

	opts := gmq.MqttQueueOptions{
		Name:      "name",
		Broadcast: true,
	}
	handlers, err := createMqttMsgRsc(&resources, opts, 1)
	Expect(err).ShouldNot(HaveOccurred())

	for _, queue := range resources.queues {
		waitQueueConnected(queue)
	}

	Expect(len(resources.queues) > 0).Should(BeTrue())
	sendQueue := resources.queues[0]
	Expect(len(handlers) > 0).Should(BeTrue())
	handler := handlers[0]

	dataset := []string{"1", "2"}
	for _, data := range dataset {
		dataBytes := []byte(data)
		go func() {
			err := sendQueue.SendMsg(context.Background(), dataBytes, gmq.MsgProps{})
			if err != nil {
				fmt.Printf("send error: %s\n", err)
			}
		}()
	}

	recvLen := 0
	retry := 150
	for ; retry > 0; retry-- {
		time.Sleep(10 * time.Millisecond)
		recvLen := len(handler.messages())
		if recvLen == 2 {
			break
		}
	}
	Expect(retry == 0).Should(BeFalse(), fmt.Sprintf("received %d/2 messages", recvLen))
	var msg1 string
	var msg2 string
	msg1, err = getMessage(handler.messages(), 0)
	Expect(err).ShouldNot(HaveOccurred())
	msg2, err = getMessage(handler.messages(), 1)
	Expect(err).ShouldNot(HaveOccurred())
	Expect(msg1 == msg2).ShouldNot(BeTrue(), "duplicate message")
}

// Send broadcast data to 3 receivers.
func mqttScenarioDataBroadcast1to3() {
	resources := mqttQueueResources{}

	opts := gmq.MqttQueueOptions{
		Name:      "name",
		Broadcast: true,
	}
	handlers, err := createMqttMsgRsc(&resources, opts, 3)
	Expect(err).ShouldNot(HaveOccurred())

	for _, queue := range resources.queues {
		waitQueueConnected(queue)
	}
	Expect(len(resources.queues) > 0).Should(BeTrue())
	sendQueue := resources.queues[0]
	Expect(len(handlers) >= 3).Should(BeTrue())
	handler1 := handlers[0]
	handler2 := handlers[1]
	handler3 := handlers[2]

	dataset := []string{"1", "2"}
	for _, data := range dataset {
		dataBytes := []byte(data)
		go func() {
			err := sendQueue.SendMsg(context.Background(), dataBytes, gmq.MsgProps{})
			if err != nil {
				fmt.Printf("send error: %s\n", err)
			}
		}()
	}

	recvLen := 0
	retry := 150
	len1 := 0
	len2 := 0
	len3 := 0
	for ; retry > 0; retry-- {
		time.Sleep(10 * time.Millisecond)
		len1 = len(handler1.messages())
		len2 = len(handler2.messages())
		len3 = len(handler3.messages())
		recvLen := len1 + len2 + len3
		if recvLen == 6 {
			break
		}
	}
	Expect(retry == 0).Should(BeFalse(), fmt.Sprintf("received %d/6 messages", recvLen))
	Expect(len1 != len2 || len2 != len3).ShouldNot(BeTrue(), "receive count not all 2")
	msg1, err := getMessage(handler1.messages(), 0)
	Expect(err).ShouldNot(HaveOccurred())
	msg2, err := getMessage(handler1.messages(), 1)
	Expect(err).ShouldNot(HaveOccurred())
	Expect(msg1 == msg2).Should(BeFalse(), "duplicate message handler 1")
	msg1, err = getMessage(handler2.messages(), 0)
	Expect(err).ShouldNot(HaveOccurred())
	msg2, err = getMessage(handler2.messages(), 1)
	Expect(err).ShouldNot(HaveOccurred())
	Expect(msg1 == msg2).Should(BeFalse(), "duplicate message handler 2")
	msg1, err = getMessage(handler3.messages(), 0)
	Expect(err).ShouldNot(HaveOccurred())
	msg2, err = getMessage(handler3.messages(), 1)
	Expect(err).ShouldNot(HaveOccurred())
	Expect(msg1 == msg2).Should(BeFalse(), "duplicate message handler 3")
}

// Send reliable data by sending data to a closed queue then it will receive after connecting.
func mqttScenarioDataReliable() {
	resources := mqttQueueResources{}

	opts := gmq.MqttQueueOptions{
		Name:     "name",
		Reliable: true,
	}
	handlers, err := createMqttMsgRsc(&resources, opts, 1)
	Expect(err).ShouldNot(HaveOccurred())

	for _, queue := range resources.queues {
		waitQueueConnected(queue)
	}

	Expect(len(handlers) > 0).Should(BeTrue())
	handler := handlers[0]

	Expect(len(resources.queues) > 0).Should(BeTrue())
	queue := resources.queues[0]
	err = queue.SendMsg(context.Background(), []byte("1"), gmq.MsgProps{})
	Expect(err).ShouldNot(HaveOccurred())
	retry := 150
	for ; retry > 0; retry-- {
		time.Sleep(10 * time.Millisecond)
		recvLen := len(handler.messages())
		if recvLen == 1 {
			msg, err := getMessage(handler.messages(), 0)
			Expect(err).ShouldNot(HaveOccurred())
			Expect(msg).Should(Equal("1"))
			break
		}
	}
	Expect(retry == 0).ShouldNot(BeTrue())

	Expect(len(resources.queues) >= 2).Should(BeTrue())
	queue = resources.queues[1]
	err = queue.Close()
	Expect(err).ShouldNot(HaveOccurred())
	queue = resources.queues[0]
	err = queue.SendMsg(context.Background(), []byte("2"), gmq.MsgProps{})
	Expect(err).ShouldNot(HaveOccurred())
	queue = resources.queues[1]
	err = queue.Connect()
	Expect(err).ShouldNot(HaveOccurred())
	retry = 150
	for ; retry > 0; retry-- {
		time.Sleep(10 * time.Millisecond)
		recvLen := len(handler.messages())
		if recvLen == 2 {
			msg, err := getMessage(handler.messages(), 1)
			Expect(err).ShouldNot(HaveOccurred())
			Expect(msg).Should(Equal("2"))
			break
		}
	}
	Expect(retry == 0).ShouldNot(BeTrue())
}

// Send unreliable data by sending data to a closed queue then it MAY receive after connecting.
func mqttScenarioDataBestEffort() {
	resources := mqttQueueResources{}

	opts := gmq.MqttQueueOptions{
		Name:     "name",
		Reliable: false,
	}
	handlers, err := createMqttMsgRsc(&resources, opts, 1)
	Expect(err).ShouldNot(HaveOccurred())

	for _, queue := range resources.queues {
		waitQueueConnected(queue)
	}

	Expect(len(handlers) > 0).Should(BeTrue())
	handler := handlers[0]

	Expect(len(resources.queues) > 0).Should(BeTrue())
	queue := resources.queues[0]
	err = queue.SendMsg(context.Background(), []byte("1"), gmq.MsgProps{})
	Expect(err).ShouldNot(HaveOccurred())
	retry := 150
	for ; retry > 0; retry-- {
		time.Sleep(10 * time.Millisecond)
		recvLen := len(handler.messages())
		if recvLen == 1 {
			msg, err := getMessage(handler.messages(), 0)
			Expect(err).ShouldNot(HaveOccurred())
			Expect(msg).Should(Equal("1"))
			break
		}
	}
	Expect(retry == 0).ShouldNot(BeTrue())

	Expect(len(resources.queues) >= 2).Should(BeTrue())
	queue = resources.queues[1]
	err = queue.Close()
	Expect(err).ShouldNot(HaveOccurred())
	queue = resources.queues[0]
	err = queue.SendMsg(context.Background(), []byte("2"), gmq.MsgProps{})
	Expect(err).ShouldNot(HaveOccurred())
	queue = resources.queues[1]
	err = queue.Connect()
	Expect(err).ShouldNot(HaveOccurred())
	retry = 150
	for ; retry > 0; retry-- {
		time.Sleep(10 * time.Millisecond)
		recvLen := len(handler.messages())
		if recvLen == 2 {
			msg, err := getMessage(handler.messages(), 1)
			Expect(err).ShouldNot(HaveOccurred())
			Expect(msg).Should(Equal("2"))
			break
		}
	}
}

// Create connected (optional) connections/queues for testing connections.
func createMqttConnRsc(
	resources *mqttQueueResources,
	handler gmq.QueueEventHandler,
	msgHandler gmq.QueueMessageHandler,
	connect bool,
) error {
	conn, err := gmq.NewMqttConnection(gmq.MqttConnectionOptions{})
	if err != nil {
		return err
	}
	testConns = append(testConns, conn)
	resources.conn = append(resources.conn, conn)
	opts := gmq.MqttQueueOptions{
		Name:   "name",
		IsRecv: true,
	}
	queue, err := gmq.NewMqttQueue(opts, conn)
	if err != nil {
		return err
	}
	testQueues = append(testQueues, queue)
	resources.queues = append(resources.queues, queue)

	if handler != nil {
		queue.SetHandler(handler)
	}
	if err := queue.SetMsgHandler(msgHandler); err != nil {
		return err
	}

	if !connect {
		return nil
	}
	if err := conn.Connect(); err != nil {
		return err
	}
	if err := queue.Connect(); err != nil {
		return err
	}
	return nil
}

// Create connected (optional) connections/queues for testing messages.
func createMqttMsgRsc(
	resources *mqttQueueResources,
	opts gmq.MqttQueueOptions,
	receiverCount int,
) ([]*testQueueRecvMsgHandler, error) {
	conn, err := gmq.NewMqttConnection(gmq.MqttConnectionOptions{
		ClientID: fmt.Sprintf("sender-%s", randomString.Generate(8)),
	})
	if err != nil {
		return nil, err
	}
	testConns = append(testConns, conn)
	resources.conn = append(resources.conn, conn)
	sendOpts := opts
	sendOpts.IsRecv = false
	queue, err := gmq.NewMqttQueue(sendOpts, conn)
	if err != nil {
		return nil, err
	}
	testQueues = append(testQueues, queue)
	resources.queues = append(resources.queues, queue)

	retHandlers := []*testQueueRecvMsgHandler{}
	for i := 0; i < receiverCount; i++ {
		var clientID string
		if opts.Reliable {
			clientID = fmt.Sprintf("receiver-%d", i)
		} else {
			clientID = fmt.Sprintf("receiver-%d-%s", i, randomString.Generate(8))
		}
		conn, err := gmq.NewMqttConnection(gmq.MqttConnectionOptions{
			ClientID:        clientID,
			NotCleanSession: opts.Reliable,
		})
		if err != nil {
			return nil, err
		}
		testConns = append(testConns, conn)
		resources.conn = append(resources.conn, conn)
		recvOpts := opts
		recvOpts.IsRecv = true
		queue, err := gmq.NewMqttQueue(recvOpts, conn)
		if err != nil {
			return nil, err
		}
		testQueues = append(testQueues, queue)
		resources.queues = append(resources.queues, queue)

		handler := &testQueueRecvMsgHandler{
			recvMessages: [][]byte{},
			ackErrors:    []string{},
			nackMessages: [][]byte{},
			nackErrors:   []string{},
		}
		queue.SetHandler(handler)
		queue.SetMsgHandler(handler)
		retHandlers = append(retHandlers, handler)
	}

	for _, conn := range resources.conn {
		if err := conn.Connect(); err != nil {
			return nil, err
		}
	}
	for _, queue := range resources.queues {
		if err := queue.Connect(); err != nil {
			return nil, err
		}
	}
	return retHandlers, nil
}

// Test `ConnectAsync()` of queues.
func mqttQueueConnectAsync() {
	conn, err := gmq.NewMqttConnection(gmq.MqttConnectionOptions{})
	Expect(err).ShouldNot(HaveOccurred())
	testConns = append(testConns, conn)
	queue, err := gmq.NewMqttQueue(gmq.MqttQueueOptions{Name: "name", IsRecv: true}, conn)
	Expect(err).ShouldNot(HaveOccurred())
	testQueues = append(testQueues, queue)
	err = queue.ConnectAsync(context.Background(), 3*time.Second)
	Expect(errors.Is(err, gmq.NoMsgHandler)).Should(BeTrue())
	Expect(queue.SetMsgHandler(&testQueueContentHandler{})).ShouldNot(HaveOccurred())

	// The queue waits for the connection.
	err = queue.ConnectAsync(context.Background(), 500*time.Millisecond)
	Expect(errors.Is(err, gmq.ConnectTimeout)).Should(BeTrue())
	Expect(conn.Connect()).ShouldNot(HaveOccurred())
	err = queue.ConnectAsync(context.Background(), 3*time.Second)
	Expect(err).ShouldNot(HaveOccurred())
	Expect(queue.Status()).Should(Equal(gmq.Connected))
}

// Send data with content types and headers.
func mqttScenarioDataContentType() {
	resources := mqttQueueResources{}

	opts := gmq.MqttQueueOptions{
		Name:     "name",
		Reliable: true,
	}
	_, err := createMqttMsgRsc(&resources, opts, 0)
	Expect(err).ShouldNot(HaveOccurred())
	sendQueue := resources.queues[0]

	recvConn, err := gmq.NewMqttConnection(gmq.MqttConnectionOptions{
		ClientID: fmt.Sprintf("receiver-%s", randomString.Generate(8)),
	})
	Expect(err).ShouldNot(HaveOccurred())
	testConns = append(testConns, recvConn)
	recvOpts := opts
	recvOpts.IsRecv = true
	recvQueue, err := gmq.NewMqttQueue(recvOpts, recvConn)
	Expect(err).ShouldNot(HaveOccurred())
	testQueues = append(testQueues, recvQueue)
	handler := &testQueueContentHandler{}
	Expect(recvQueue.SetMsgHandler(handler)).ShouldNot(HaveOccurred())
	Expect(recvConn.Connect()).ShouldNot(HaveOccurred())
	connectQueueWait(recvQueue)
	waitQueueConnected(sendQueue)

	testDataContentType(sendQueue, handler)
}

// Send data with nack. MQTT drops nacked messages.
func mqttScenarioDataNack() {
	resources := mqttQueueResources{}
	handlers, err := createMqttMsgRsc(&resources, gmq.MqttQueueOptions{
		Name:      "name",
		Broadcast: true,
		Reliable:  true,
	}, 1)
	Expect(err).ShouldNot(HaveOccurred())
	for _, queue := range resources.queues {
		waitQueueConnected(queue)
	}
	sendQueue := resources.queues[0]
	handler := handlers[0]

	handler.useNackMutex.Lock()
	handler.useNack = true
	handler.useNackMutex.Unlock()
	Expect(sendQueue.SendMsg(context.Background(), []byte("1"), gmq.MsgProps{})).
		ShouldNot(HaveOccurred())
	for retry := 150; retry > 0 && len(handler.nacks()) == 0; retry-- {
		time.Sleep(10 * time.Millisecond)
	}
	Expect(handler.nacks()).Should(Equal([][]byte{[]byte("1")}))

	handler.useNackMutex.Lock()
	handler.useNack = false
	handler.useNackMutex.Unlock()
	Expect(sendQueue.SendMsg(context.Background(), []byte("2"), gmq.MsgProps{})).
		ShouldNot(HaveOccurred())
	for retry := 150; retry > 0 && len(handler.messages()) == 0; retry-- {
		time.Sleep(10 * time.Millisecond)
	}
	time.Sleep(500 * time.Millisecond)
	Expect(handler.messages()).Should(Equal([][]byte{[]byte("2")}))
	Expect(handler.nacks()).Should(Equal([][]byte{[]byte("1")}))
}

// Test receive maximum and acknowledgements.
func mqttScenarioDataReceiveMaximum() {
	name := "receive-max"
	sendConn, err := gmq.NewMqttConnection(gmq.MqttConnectionOptions{
		ClientID: fmt.Sprintf("sender-%s", randomString.Generate(8)),
	})
	Expect(err).ShouldNot(HaveOccurred())
	testConns = append(testConns, sendConn)
	recvConn, err := gmq.NewMqttConnection(gmq.MqttConnectionOptions{
		ClientID:       fmt.Sprintf("receiver-%s", randomString.Generate(8)),
		ReceiveMaximum: 1,
	})
	Expect(err).ShouldNot(HaveOccurred())
	testConns = append(testConns, recvConn)

	opts := gmq.MqttQueueOptions{Name: name, Reliable: true, Broadcast: true}
	sendQueue, err := gmq.NewMqttQueue(opts, sendConn)
	Expect(err).ShouldNot(HaveOccurred())
	testQueues = append(testQueues, sendQueue)
	opts.IsRecv = true
	recvQueue, err := gmq.NewMqttQueue(opts, recvConn)
	Expect(err).ShouldNot(HaveOccurred())
	testQueues = append(testQueues, recvQueue)
	handler := &testQueueHoldMsgHandler{}
	Expect(recvQueue.SetMsgHandler(handler)).ShouldNot(HaveOccurred())

	Expect(sendConn.Connect()).ShouldNot(HaveOccurred())
	Expect(recvConn.Connect()).ShouldNot(HaveOccurred())
	connectQueueWait(sendQueue)
	connectQueueWait(recvQueue)

	for _, payload := range []string{"1", "2"} {
		Expect(sendQueue.SendMsg(context.Background(), []byte(payload), gmq.MsgProps{})).
			ShouldNot(HaveOccurred())
	}

	// Only the first message is received before acknowledging.
	time.Sleep(500 * time.Millisecond)
	messages := handler.take()
	Expect(len(messages)).Should(Equal(1))
	first := messages[0]
	Expect(first.Payload()).Should(Equal([]byte("1")))
	Expect(first.Ack()).ShouldNot(HaveOccurred())
	// Acknowledging again is skipped and does not close the connection.
	Expect(first.Ack()).ShouldNot(HaveOccurred())

	var second gmq.Message
	for retry := 150; retry > 0 && second == nil; retry-- {
		time.Sleep(10 * time.Millisecond)
		if messages := handler.take(); len(messages) > 0 {
			second = messages[0]
		}
	}
	Expect(second).ShouldNot(BeNil(), "cannot receive 2")
	Expect(second.Payload()).Should(Equal([]byte("2")))
	Expect(recvConn.Status()).Should(Equal(gmq.Connected))

	// Acknowledging after closing the connection is skipped.
	Expect(recvConn.Close()).ShouldNot(HaveOccurred())
	Expect(second.Ack()).ShouldNot(HaveOccurred())
}

// Test the packet size limit.
func mqttScenarioDataPacketSize() {
	const maxPacketSize = 1024
	name := "name"

	sendConn, err := gmq.NewMqttConnection(gmq.MqttConnectionOptions{
		ClientID:      fmt.Sprintf("sender-%s", randomString.Generate(8)),
		MaxPacketSize: maxPacketSize,
	})
	Expect(err).ShouldNot(HaveOccurred())
	testConns = append(testConns, sendConn)
	recvConn, err := gmq.NewMqttConnection(gmq.MqttConnectionOptions{
		ClientID: fmt.Sprintf("receiver-%s", randomString.Generate(8)),
	})
	Expect(err).ShouldNot(HaveOccurred())
	testConns = append(testConns, recvConn)

	queues := []*gmq.MqttQueue{}
	for _, reliable := range []bool{false, true} {
		queue, err := gmq.NewMqttQueue(gmq.MqttQueueOptions{
			Name:      name,
			Reliable:  reliable,
			Broadcast: true,
		}, sendConn)
		Expect(err).ShouldNot(HaveOccurred())
		testQueues = append(testQueues, queue)
		queues = append(queues, queue)
	}
	recvQueue, err := gmq.NewMqttQueue(gmq.MqttQueueOptions{
		Name:      name,
		IsRecv:    true,
		Broadcast: true,
	}, recvConn)
	Expect(err).ShouldNot(HaveOccurred())
	testQueues = append(testQueues, recvQueue)
	handler := &testQueueRecvMsgHandler{}
	Expect(recvQueue.SetMsgHandler(handler)).ShouldNot(HaveOccurred())

	Expect(sendConn.Connect()).ShouldNot(HaveOccurred())
	Expect(recvConn.Connect()).ShouldNot(HaveOccurred())
	for _, queue := range queues {
		connectQueueWait(queue)
	}
	connectQueueWait(recvQueue)

	// Fixed header (1 byte) + Remaining Length (2 bytes) + topic length (2 bytes) + topic +
	// properties length (1 byte), and the packet identifier (2 bytes) for QoS 1.
	qos0PayloadLen := maxPacketSize - 3 - 2 - len(name) - 1
	qos1PayloadLen := qos0PayloadLen - 2
	// The content type property: identifier (1 byte) + string length (2 bytes) + string.
	ct := gmq.MsgProps{ContentType: "abc"}
	ctLen := 1 + 2 + 3
	// The user property: identifier (1 byte) + key length (2 bytes) + key + value length (2
	// bytes) + value.
	header := gmq.MsgProps{Headers: []gmq.MsgHeader{{Name: "k", Value: "vv"}}}
	headerLen := 1 + 2 + 1 + 2 + 2
	none := gmq.MsgProps{}
	dataset := []struct {
		queue *gmq.MqttQueue
		len   int
		ok    bool
		props gmq.MsgProps
	}{
		{queues[0], qos0PayloadLen + 1, false, none},
		{queues[1], qos1PayloadLen + 1, false, none},
		{queues[1], qos0PayloadLen, false, none},
		{queues[0], qos0PayloadLen - ctLen + 1, false, ct},
		{queues[0], qos0PayloadLen - headerLen + 1, false, header},
		{queues[0], qos0PayloadLen, true, none},
		{queues[1], qos1PayloadLen, true, none},
		{queues[0], qos0PayloadLen - ctLen, true, ct},
		{queues[0], qos0PayloadLen - headerLen, true, header},
	}
	for i, data := range dataset {
		desc := fmt.Sprintf("case %d", i)
		err := data.queue.CheckMsgSize(data.len, data.props)
		if data.ok {
			Expect(err).ShouldNot(HaveOccurred(), desc)
		} else {
			Expect(errors.Is(err, gmq.PacketTooLarge)).Should(BeTrue(), desc)
		}
		err = data.queue.SendMsg(context.Background(), []byte(strings.Repeat("a", data.len)),
			data.props)
		if data.ok {
			Expect(err).ShouldNot(HaveOccurred(), desc)
		} else {
			Expect(errors.Is(err, gmq.PacketTooLarge)).Should(BeTrue(), desc)
		}
	}

	retry := 150
	for ; retry > 0; retry-- {
		time.Sleep(10 * time.Millisecond)
		if len(handler.messages()) == 4 {
			break
		}
	}
	Expect(retry).ShouldNot(BeZero(), fmt.Sprintf("received %d/4", len(handler.messages())))
	lens := []int{}
	for _, msg := range handler.messages() {
		lens = append(lens, len(msg))
	}
	slices.Sort(lens)
	expectLens := []int{qos0PayloadLen - ctLen, qos0PayloadLen - headerLen, qos1PayloadLen,
		qos0PayloadLen}
	slices.Sort(expectLens)
	Expect(lens).Should(Equal(expectLens))
}

// Test PUBACK results of reliable queues.
func mqttScenarioDataConfirm() {
	conn, err := gmq.NewMqttConnection(gmq.MqttConnectionOptions{
		ClientID: fmt.Sprintf("sender-%s", randomString.Generate(8)),
	})
	Expect(err).ShouldNot(HaveOccurred())
	testConns = append(testConns, conn)
	unicast, err := gmq.NewMqttQueue(gmq.MqttQueueOptions{
		Name:     "confirm-unicast",
		Reliable: true,
	}, conn)
	Expect(err).ShouldNot(HaveOccurred())
	testQueues = append(testQueues, unicast)
	broadcast, err := gmq.NewMqttQueue(gmq.MqttQueueOptions{
		Name:      "confirm-broadcast",
		Reliable:  true,
		Broadcast: true,
	}, conn)
	Expect(err).ShouldNot(HaveOccurred())
	testQueues = append(testQueues, broadcast)
	connectWait(conn)
	connectQueueWait(unicast)
	connectQueueWait(broadcast)

	// Messages without receivers are unroutable for unicast and ok for broadcast.
	err = unicast.SendMsg(context.Background(), []byte("unicast"), gmq.MsgProps{})
	Expect(errors.Is(err, gmq.Unroutable)).Should(BeTrue(), fmt.Sprintf("%v", err))
	err = broadcast.SendMsg(context.Background(), []byte("broadcast"), gmq.MsgProps{})
	Expect(err).ShouldNot(HaveOccurred())

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err = broadcast.SendMsg(ctx, []byte("cancel"), gmq.MsgProps{})
	Expect(errors.Is(err, context.Canceled)).Should(BeTrue(), fmt.Sprintf("%v", err))
}

// Test reconnecting after the broker kicks the connection.
func mqttScenarioKick() {
	for _, notCleanSession := range []bool{false, true} {
		desc := fmt.Sprintf("notCleanSession %t", notCleanSession)
		sendConn, err := gmq.NewMqttConnection(gmq.MqttConnectionOptions{
			ClientID: fmt.Sprintf("sender-%s", randomString.Generate(8)),
		})
		Expect(err).ShouldNot(HaveOccurred())
		testConns = append(testConns, sendConn)
		recvClientID := fmt.Sprintf("receiver-%s", randomString.Generate(8))
		recvConn, err := gmq.NewMqttConnection(gmq.MqttConnectionOptions{
			ClientID:        recvClientID,
			NotCleanSession: notCleanSession,
		})
		Expect(err).ShouldNot(HaveOccurred())
		testConns = append(testConns, recvConn)

		opts := gmq.MqttQueueOptions{Name: "kick", Reliable: true, Broadcast: true}
		sendQueue, err := gmq.NewMqttQueue(opts, sendConn)
		Expect(err).ShouldNot(HaveOccurred())
		testQueues = append(testQueues, sendQueue)
		opts.IsRecv = true
		recvQueue, err := gmq.NewMqttQueue(opts, recvConn)
		Expect(err).ShouldNot(HaveOccurred())
		testQueues = append(testQueues, recvQueue)
		handler := &testQueueRecvMsgHandler{}
		reconnectHandler := &testQueueReconnectHandler{}
		recvQueue.SetHandler(reconnectHandler)
		Expect(recvQueue.SetMsgHandler(handler)).ShouldNot(HaveOccurred())
		connHandler := &testConnStatusHandler{}
		recvConn.AddHandler(connHandler)

		connectWait(sendConn)
		connectWait(recvConn)
		connectQueueWait(sendQueue)
		connectQueueWait(recvQueue)

		connStatus, unsubConn := recvConn.SubscribeStatus()
		kickEmqxClient(recvClientID)
		Expect(waitStatusChannel(connStatus, 3*time.Second, func(s gmq.Status) bool {
			return s != gmq.Connected
		})).ShouldNot(HaveOccurred(), desc)
		Expect(waitStatusChannel(connStatus, 5*time.Second, func(s gmq.Status) bool {
			return s == gmq.Connected
		})).ShouldNot(HaveOccurred(), desc)
		unsubConn()
		Expect(waitQueueStatus(recvQueue, 3*time.Second, func(s gmq.Status) bool {
			return s == gmq.Connected
		})).ShouldNot(HaveOccurred(), desc)
		Expect(reconnectHandler.recvConneting.Load()).Should(BeTrue(), desc)
		Expect(connHandler.has(gmq.Disconnected)).Should(BeTrue(), desc)
		Expect(connHandler.has(gmq.Connecting)).Should(BeTrue(), desc)

		Expect(sendQueue.SendMsg(context.Background(), []byte("after-kick"), gmq.MsgProps{})).
			ShouldNot(HaveOccurred(), desc)
		for retry := 150; retry > 0 && len(handler.messages()) == 0; retry-- {
			time.Sleep(10 * time.Millisecond)
		}
		Expect(handler.messages()).Should(Equal([][]byte{[]byte("after-kick")}), desc)
		clearState()
	}
}
