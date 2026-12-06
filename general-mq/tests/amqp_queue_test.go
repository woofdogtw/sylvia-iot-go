package tests

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	. "github.com/onsi/ginkgo"
	. "github.com/onsi/gomega"

	gmq "github.com/woofdogtw/sylvia-iot-go/general-mq"
)

type amqpQueueResources struct {
	conn   []*gmq.AmqpConnection
	queues []*gmq.AmqpQueue
}

// Test default options.
func amqpNewQueueDefault() {
	conn, err := gmq.NewAmqpConnection(gmq.AmqpConnectionOptions{})
	Expect(err).ShouldNot(HaveOccurred())
	Expect(conn).ShouldNot(BeNil())

	opts := gmq.AmqpQueueOptions{
		Name: "name",
	}
	queue, err := gmq.NewAmqpQueue(opts, conn)
	Expect(err).ShouldNot(HaveOccurred())
	Expect(queue).ShouldNot(BeNil())
}

// Test options with wrong values.
func amqpNewQueueWrongOpts() {
	conn, err := gmq.NewAmqpConnection(gmq.AmqpConnectionOptions{})
	Expect(err).ShouldNot(HaveOccurred())

	opts := gmq.AmqpQueueOptions{}
	_, err = gmq.NewAmqpQueue(opts, nil)
	Expect(err).Should(HaveOccurred())

	opts = gmq.AmqpQueueOptions{}
	_, err = gmq.NewAmqpQueue(opts, conn)
	Expect(err).Should(HaveOccurred())

	opts = gmq.AmqpQueueOptions{
		Name: "A@",
	}
	_, err = gmq.NewAmqpQueue(opts, conn)
	Expect(err).Should(HaveOccurred())

	opts = gmq.AmqpQueueOptions{
		Name:   "name",
		IsRecv: true,
	}
	_, err = gmq.NewAmqpQueue(opts, conn)
	Expect(err).Should(HaveOccurred())
}

// Test queue properties after `NewAmqpQueue()`.
func amqpQueueProperties() {
	conn, err := gmq.NewAmqpConnection(gmq.AmqpConnectionOptions{})
	Expect(err).ShouldNot(HaveOccurred())
	Expect(conn).ShouldNot(BeNil())

	opts := gmq.AmqpQueueOptions{
		Name: "name-send",
	}
	queue, err := gmq.NewAmqpQueue(opts, conn)
	Expect(err).ShouldNot(HaveOccurred())
	Expect(queue).ShouldNot(BeNil())
	Expect(queue.Name()).Should(Equal(opts.Name))
	Expect(queue.IsRecv()).Should(BeFalse())
	Expect(queue.Status()).Should(Equal(gmq.Closed))

	opts = gmq.AmqpQueueOptions{
		Name:     "name-recv",
		IsRecv:   true,
		Prefetch: 1,
	}
	queue, err = gmq.NewAmqpQueue(opts, conn)
	Expect(err).ShouldNot(HaveOccurred())
	Expect(queue).ShouldNot(BeNil())
	Expect(queue.Name()).Should(Equal(opts.Name))
	Expect(queue.IsRecv()).Should(BeTrue())
	Expect(queue.Status()).Should(Equal(gmq.Closed))
}

// Test `Connect()` without handlers.
func amqpQueueConnectNoHandler() {
	conn, err := gmq.NewAmqpConnection(gmq.AmqpConnectionOptions{})
	Expect(err).ShouldNot(HaveOccurred())
	Expect(conn).ShouldNot(BeNil())
	testConns = append(testConns, conn)
	opts := gmq.AmqpQueueOptions{
		Name:     "name",
		IsRecv:   true,
		Prefetch: 1,
	}
	queue, err := gmq.NewAmqpQueue(opts, conn)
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
func amqpQueueConnectWithHandler() {
	resources := amqpQueueResources{}

	handler := testQueueConnectHandler{}
	err := createAmqpConnRsc(&resources, &handler, &handler, true)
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
func amqpQueueConnectAfterConnect() {
	conn, err := gmq.NewAmqpConnection(gmq.AmqpConnectionOptions{})
	Expect(err).ShouldNot(HaveOccurred())
	Expect(conn).ShouldNot(BeNil())
	testConns = append(testConns, conn)
	opts := gmq.AmqpQueueOptions{
		Name:     "name",
		IsRecv:   true,
		Prefetch: 1,
	}
	queue, err := gmq.NewAmqpQueue(opts, conn)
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
func amqpQueueClearHandler() {
	resources := amqpQueueResources{}

	handler := testQueueRemoveHandler{}
	err := createAmqpConnRsc(&resources, &handler, &handler, true)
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
func amqpQueueClose() {
	resources := amqpQueueResources{}

	handler := testQueueCloseHandler{}
	err := createAmqpConnRsc(&resources, &handler, &handler, true)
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
func amqpQueueCloseAfterClose() {
	resources := amqpQueueResources{}

	handler := testQueueCloseHandler{}
	err := createAmqpConnRsc(&resources, &handler, &handler, true)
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
func amqpQueueSendError() {
	conn, err := gmq.NewAmqpConnection(gmq.AmqpConnectionOptions{})
	Expect(err).ShouldNot(HaveOccurred())
	Expect(conn).ShouldNot(BeNil())

	opts := gmq.AmqpQueueOptions{
		Name:     "name",
		IsRecv:   true,
		Prefetch: 1,
	}
	queue, err := gmq.NewAmqpQueue(opts, conn)
	Expect(err).ShouldNot(HaveOccurred())
	Expect(queue).ShouldNot(BeNil())

	err = queue.Connect()
	Expect(err).Should(HaveOccurred())

	err = queue.SetMsgHandler(nil)
	Expect(err).Should(HaveOccurred())

	err = queue.SendMsg(context.Background(), []byte(""), gmq.MsgProps{})
	Expect(err).Should(HaveOccurred())

	opts = gmq.AmqpQueueOptions{
		Name:   "name",
		IsRecv: false,
	}
	queue, err = gmq.NewAmqpQueue(opts, conn)
	Expect(err).ShouldNot(HaveOccurred())
	Expect(queue).ShouldNot(BeNil())

	err = queue.SendMsg(context.Background(), []byte(""), gmq.MsgProps{})
	Expect(err).Should(HaveOccurred())
}

// Test reconnect by closing/connecting the associated connection.
func amqpScenarioReconnect() {
	resources := amqpQueueResources{}

	handler := testQueueReconnectHandler{}
	err := createAmqpConnRsc(&resources, &handler, &handler, true)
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
func amqpScenarioDataUnicast1to1() {
	resources := amqpQueueResources{}

	opts := gmq.AmqpQueueOptions{
		Name: "name",
	}
	handlers, err := createAmqpMsgRsc(&resources, opts, 1)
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
func amqpScenarioDataUnicast1to3() {
	resources := amqpQueueResources{}

	opts := gmq.AmqpQueueOptions{
		Name: "name",
	}
	handlers, err := createAmqpMsgRsc(&resources, opts, 3)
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
func amqpScenarioDataBroadcast1to1() {
	resources := amqpQueueResources{}

	opts := gmq.AmqpQueueOptions{
		Name:      "name",
		Broadcast: true,
	}
	handlers, err := createAmqpMsgRsc(&resources, opts, 1)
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
func amqpScenarioDataBroadcast1to3() {
	resources := amqpQueueResources{}

	opts := gmq.AmqpQueueOptions{
		Name:      "name",
		Broadcast: true,
	}
	handlers, err := createAmqpMsgRsc(&resources, opts, 3)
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
func amqpScenarioDataReliable() {
	resources := amqpQueueResources{}

	opts := gmq.AmqpQueueOptions{
		Name:     "name",
		Reliable: true,
	}
	handlers, err := createAmqpMsgRsc(&resources, opts, 1)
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

// Send unreliable data by sending data to a closed queue then it SHOULD receive after connecting
// because of AMQP.
func amqpScenarioDataBestEffort() {
	resources := amqpQueueResources{}

	opts := gmq.AmqpQueueOptions{
		Name:     "name",
		Reliable: false,
	}
	handlers, err := createAmqpMsgRsc(&resources, opts, 1)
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

// Send persistent data by sending data to a closed queue then it will receive after connecting.
func amqpScenarioDataPersistent() {
	resources := amqpQueueResources{}

	opts := gmq.AmqpQueueOptions{
		Name:       "name",
		Reliable:   true,
		Persistent: true,
	}
	handlers, err := createAmqpMsgRsc(&resources, opts, 1)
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

// Test NACK and then the queue will receive the data again.
func amqpScenarioDataNack() {
	resources := amqpQueueResources{}

	opts := gmq.AmqpQueueOptions{
		Name:     "name",
		Reliable: true,
	}
	handlers, err := createAmqpMsgRsc(&resources, opts, 1)
	Expect(err).ShouldNot(HaveOccurred())

	for _, queue := range resources.queues {
		waitQueueConnected(queue)
	}

	Expect(len(handlers) > 0).Should(BeTrue())
	handler := handlers[0]

	handler.useNackMutex.Lock()
	handler.useNack = true
	handler.useNackMutex.Unlock()

	Expect(len(resources.queues) > 0).Should(BeTrue())
	queue := resources.queues[0]
	err = queue.SendMsg(context.Background(), []byte("1"), gmq.MsgProps{})
	Expect(err).ShouldNot(HaveOccurred())
	retry := 150
	for ; retry > 0; retry-- {
		time.Sleep(10 * time.Millisecond)
		recvLen := len(handler.nacks())
		if recvLen > 0 {
			break
		}
	}
	Expect(retry == 0).ShouldNot(BeTrue())

	handler.useNackMutex.Lock()
	handler.useNack = false
	handler.useNackMutex.Unlock()

	retry = 150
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
}

// Create connected (optional) connections/queues for testing connections.
func createAmqpConnRsc(
	resources *amqpQueueResources,
	handler gmq.QueueEventHandler,
	msgHandler gmq.QueueMessageHandler,
	connect bool,
) error {
	conn, err := gmq.NewAmqpConnection(gmq.AmqpConnectionOptions{})
	if err != nil {
		return err
	}
	testConns = append(testConns, conn)
	resources.conn = append(resources.conn, conn)
	opts := gmq.AmqpQueueOptions{
		Name:     "name",
		IsRecv:   true,
		Prefetch: 1,
	}
	queue, err := gmq.NewAmqpQueue(opts, conn)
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
func createAmqpMsgRsc(
	resources *amqpQueueResources,
	opts gmq.AmqpQueueOptions,
	receiverCount int,
) ([]*testQueueRecvMsgHandler, error) {
	conn, err := gmq.NewAmqpConnection(gmq.AmqpConnectionOptions{})
	if err != nil {
		return nil, err
	}
	testConns = append(testConns, conn)
	resources.conn = append(resources.conn, conn)
	sendOpts := opts
	sendOpts.IsRecv = false
	queue, err := gmq.NewAmqpQueue(sendOpts, conn)
	if err != nil {
		return nil, err
	}
	testQueues = append(testQueues, queue)
	resources.queues = append(resources.queues, queue)

	retHandlers := []*testQueueRecvMsgHandler{}
	for i := 0; i < receiverCount; i++ {
		recvOpts := opts
		recvOpts.IsRecv = true
		recvOpts.Prefetch = 1
		queue, err := gmq.NewAmqpQueue(recvOpts, conn)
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
func amqpQueueConnectAsync() {
	conn, err := gmq.NewAmqpConnection(gmq.AmqpConnectionOptions{})
	Expect(err).ShouldNot(HaveOccurred())
	testConns = append(testConns, conn)
	queue, err := gmq.NewAmqpQueue(gmq.AmqpQueueOptions{Name: "name"}, conn)
	Expect(err).ShouldNot(HaveOccurred())
	testQueues = append(testQueues, queue)

	// The queue waits for the connection.
	err = queue.ConnectAsync(context.Background(), 500*time.Millisecond)
	Expect(errors.Is(err, gmq.ConnectTimeout)).Should(BeTrue())
	Expect(conn.Connect()).ShouldNot(HaveOccurred())
	err = queue.ConnectAsync(context.Background(), 3*time.Second)
	Expect(err).ShouldNot(HaveOccurred())
	Expect(queue.Status()).Should(Equal(gmq.Connected))

	recvQueue, err := gmq.NewAmqpQueue(gmq.AmqpQueueOptions{
		Name:     "name",
		IsRecv:   true,
		Prefetch: 1,
	}, conn)
	Expect(err).ShouldNot(HaveOccurred())
	testQueues = append(testQueues, recvQueue)
	err = recvQueue.ConnectAsync(context.Background(), 3*time.Second)
	Expect(errors.Is(err, gmq.NoMsgHandler)).Should(BeTrue())
}

// Test declare errors are reported by handlers and `SubscribeErrors()`.
func amqpQueueDeclareError() {
	const exchange = "conflict.exchange"
	const queueName = "conflict.queue"
	putRabbitmqRsc("exchanges", exchange, `{"type":"direct","durable":false}`)
	putRabbitmqRsc("queues", queueName, `{"durable":true,"arguments":{"x-max-length":10}}`)
	defer func() {
		deleteRabbitmqRsc("exchanges", exchange)
		deleteRabbitmqRsc("queues", queueName)
	}()

	conn, err := gmq.NewAmqpConnection(gmq.AmqpConnectionOptions{})
	Expect(err).ShouldNot(HaveOccurred())
	testConns = append(testConns, conn)
	handler := &testQueueErrorHandler{}
	// The fanout exchange conflicts with the direct one, and the queue without arguments conflicts
	// with the one with `x-max-length`.
	optsList := []gmq.AmqpQueueOptions{
		{Name: exchange, IsRecv: true, Broadcast: true, Prefetch: 1},
		{Name: queueName},
	}
	queues := []gmq.GmqQueue{}
	for _, opts := range optsList {
		queue, err := gmq.NewAmqpQueue(opts, conn)
		Expect(err).ShouldNot(HaveOccurred())
		testQueues = append(testQueues, queue)
		queues = append(queues, queue)
		queue.SetHandler(handler)
		Expect(queue.SetMsgHandler(handler)).ShouldNot(HaveOccurred())
	}
	errs, unsub := queues[1].SubscribeErrors()
	defer unsub()
	for _, queue := range queues {
		Expect(queue.Connect()).ShouldNot(HaveOccurred())
	}
	Expect(conn.Connect()).ShouldNot(HaveOccurred())

	found := false
	for retry := retry10Ms; retry > 0 && !found; retry-- {
		time.Sleep(10 * time.Millisecond)
		errList := handler.getErrors()
		foundExchange := slices.ContainsFunc(errList, func(e string) bool {
			return strings.HasPrefix(e, exchange)
		})
		foundQueue := slices.ContainsFunc(errList, func(e string) bool {
			return strings.HasPrefix(e, queueName)
		})
		found = foundExchange && foundQueue
	}
	Expect(found).Should(BeTrue(), fmt.Sprintf("errors: %v", handler.getErrors()))
	select {
	case err := <-errs:
		Expect(err).Should(HaveOccurred())
	default:
		Fail("should receive the declare error")
	}
	for _, queue := range queues {
		Expect(queue.Status()).ShouldNot(Equal(gmq.Connected))
	}
}

// Test status subscriptions for closing by the broker.
func amqpQueueStatusClosedByBroker() {
	existing := rabbitmqConnectionNames()
	conn, err := gmq.NewAmqpConnection(gmq.AmqpConnectionOptions{ReconnectMS: 10000})
	Expect(err).ShouldNot(HaveOccurred())
	testConns = append(testConns, conn)
	queue, err := gmq.NewAmqpQueue(gmq.AmqpQueueOptions{
		Name:        "watch.queue",
		ReconnectMS: 10000,
	}, conn)
	Expect(err).ShouldNot(HaveOccurred())
	testQueues = append(testQueues, queue)
	connectWait(conn)
	connectQueueWait(queue)

	connStatus, unsubConn := conn.SubscribeStatus()
	defer unsubConn()
	queueStatus, unsubQueue := queue.SubscribeStatus()
	defer unsubQueue()

	closeRabbitmqConnections(existing)
	notConnected := func(s gmq.Status) bool { return s != gmq.Connected }
	Expect(waitStatusChannel(connStatus, 3*time.Second, notConnected)).
		ShouldNot(HaveOccurred(), "connection not disconnected by events")
	Expect(waitStatusChannel(queueStatus, 3*time.Second, notConnected)).
		ShouldNot(HaveOccurred(), "queue not disconnected by events")
}

// Send data with content types and headers.
func amqpScenarioDataContentType() {
	resources := amqpQueueResources{}

	opts := gmq.AmqpQueueOptions{
		Name:     "name",
		Reliable: true,
	}
	_, err := createAmqpMsgRsc(&resources, opts, 0)
	Expect(err).ShouldNot(HaveOccurred())
	sendQueue := resources.queues[0]

	recvOpts := opts
	recvOpts.IsRecv = true
	recvOpts.Prefetch = 1
	recvQueue, err := gmq.NewAmqpQueue(recvOpts, resources.conn[0])
	Expect(err).ShouldNot(HaveOccurred())
	testQueues = append(testQueues, recvQueue)
	handler := &testQueueContentHandler{}
	Expect(recvQueue.SetMsgHandler(handler)).ShouldNot(HaveOccurred())
	connectQueueWait(recvQueue)
	waitQueueConnected(sendQueue)

	// AMQP does not limit the message size.
	Expect(sendQueue.CheckMsgSize(1<<30, gmq.MsgProps{ContentType: "text/plain"})).
		ShouldNot(HaveOccurred())

	testDataContentType(sendQueue, handler)
}

// Test publisher confirms.
func amqpScenarioDataConfirm() {
	const queueName = "confirm.queue"
	defer deleteRabbitmqRsc("queues", queueName)

	resources := amqpQueueResources{}
	_, err := createAmqpMsgRsc(&resources, gmq.AmqpQueueOptions{
		Name:     queueName,
		Reliable: true,
	}, 0)
	Expect(err).ShouldNot(HaveOccurred())
	queue := resources.queues[0]
	waitQueueConnected(queue)

	Expect(queue.SendMsg(context.Background(), []byte("ack"), gmq.MsgProps{})).
		ShouldNot(HaveOccurred())

	// Cancelling a sending should not break the order of delivery tags.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err = queue.SendMsg(ctx, []byte("cancel"), gmq.MsgProps{})
	Expect(errors.Is(err, context.Canceled)).Should(BeTrue())

	var wg sync.WaitGroup
	errs := make(chan error, 50)
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- queue.SendMsg(context.Background(), []byte(strconv.Itoa(i)), gmq.MsgProps{})
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		Expect(err).ShouldNot(HaveOccurred())
	}

	deleteRabbitmqRsc("queues", queueName)
	err = queue.SendMsg(context.Background(), []byte("unroutable"), gmq.MsgProps{})
	Expect(errors.Is(err, gmq.Unroutable)).Should(BeTrue(), fmt.Sprintf("%v", err))

	putRabbitmqRsc("queues", queueName,
		`{"durable":true,"arguments":{"x-max-length":0,"x-overflow":"reject-publish"}}`)
	err = queue.SendMsg(context.Background(), []byte("nack"), gmq.MsgProps{})
	Expect(errors.Is(err, gmq.Nacked)).Should(BeTrue(), fmt.Sprintf("%v", err))
}

// Test publisher confirms with the channel closed by the broker.
func amqpScenarioDataConfirmClosed() {
	const exchange = "confirm.exchange"
	defer deleteRabbitmqRsc("exchanges", exchange)

	resources := amqpQueueResources{}
	_, err := createAmqpMsgRsc(&resources, gmq.AmqpQueueOptions{
		Name:      exchange,
		Reliable:  true,
		Broadcast: true,
	}, 0)
	Expect(err).ShouldNot(HaveOccurred())
	queue := resources.queues[0]
	waitQueueConnected(queue)

	// Broadcast messages without receivers are not errors.
	Expect(queue.SendMsg(context.Background(), []byte("no-receiver"), gmq.MsgProps{})).
		ShouldNot(HaveOccurred())

	// The broker closes the channel when publishing to a deleted exchange.
	status, unsubStatus := queue.SubscribeStatus()
	defer unsubStatus()
	deleteRabbitmqRsc("exchanges", exchange)
	err = queue.SendMsg(context.Background(), []byte("closed"), gmq.MsgProps{})
	Expect(errors.Is(err, gmq.ConnectionLost)).Should(BeTrue(), fmt.Sprintf("%v", err))
	err = queue.SendMsg(context.Background(), []byte("after-closed"), gmq.MsgProps{})
	Expect(errors.Is(err, gmq.NotConnected)).Should(BeTrue(), fmt.Sprintf("%v", err))

	// The queue reconnects with a new channel and declares the exchange again. Wait for leaving
	// `Connected` first because the queue may not have noticed the closed channel yet.
	Expect(waitStatusChannel(status, 3*time.Second, func(s gmq.Status) bool {
		return s != gmq.Connected
	})).ShouldNot(HaveOccurred())
	Expect(waitStatusChannel(status, 3*time.Second, func(s gmq.Status) bool {
		return s == gmq.Connected
	})).ShouldNot(HaveOccurred())
	Expect(queue.SendMsg(context.Background(), []byte("reconnected"), gmq.MsgProps{})).
		ShouldNot(HaveOccurred())
}

// Send data with content types and headers and check the received data.
func testDataContentType(sendQueue gmq.GmqQueue, handler *testQueueContentHandler) {
	dataset := []struct {
		payload string
		props   gmq.MsgProps
	}{
		{"1", gmq.MsgProps{
			ContentType: "application/x-protobuf",
			Headers:     []gmq.MsgHeader{{Name: "k1", Value: "v1"}, {Name: "k2", Value: "v2"}},
		}},
		{"2", gmq.MsgProps{}},
		{"3", gmq.MsgProps{Headers: []gmq.MsgHeader{{Name: "k", Value: "v"}}}},
	}
	for _, data := range dataset {
		err := sendQueue.SendMsg(context.Background(), []byte(data.payload), data.props)
		Expect(err).ShouldNot(HaveOccurred())
	}

	retry := 150
	for ; retry > 0; retry-- {
		time.Sleep(10 * time.Millisecond)
		if len(handler.contents()) == 3 {
			break
		}
	}
	Expect(retry).ShouldNot(BeZero(), fmt.Sprintf("received %d/3", len(handler.contents())))
	Expect(handler.contents()).Should(Equal([]testRecvContent{
		{"1", "application/x-protobuf",
			[]gmq.MsgHeader{{Name: "k1", Value: "v1"}, {Name: "k2", Value: "v2"}}},
		{"2", "", nil},
		{"3", "", []gmq.MsgHeader{{Name: "k", Value: "v"}}},
	}))
}
