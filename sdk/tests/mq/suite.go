package mq

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"sync"
	"time"

	. "github.com/onsi/ginkgo"
	. "github.com/onsi/gomega"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"

	gmq "github.com/woofdogtw/sylvia-iot-go/general-mq"

	"github.com/woofdogtw/sylvia-iot-go/sdk/mq"
)

type MqEngine int

// The handler of broker side queues that records messages.
type brokerRecvHandler struct {
	mutex    sync.Mutex
	messages []brokerRecvMsg
}

// The message received by the broker side queue.
type brokerRecvMsg struct {
	payload     []byte
	contentType string
	headers     []gmq.MsgHeader
}

const (
	EngineRabbitMQ MqEngine = iota
	EngineEMQX

	mqttSharedPrefix = "$share/sylvia-iot-sdk/"
	timeFormat       = "2006-01-02T15:04:05.999Z"
	// The timeout to wait for conditions.
	waitTimeout = 3 * time.Second
	// The RabbitMQ management API.
	rabbitmqAPI = "http://guest:guest@localhost:15672/api"
)

var (
	testMqEngine     MqEngine
	testMgrConns     = mq.NewConnectionPool()
	testAppMgrs      []*mq.ApplicationMgr
	testNetMgrs      []*mq.NetworkMgr
	testAppNetConn   gmq.GmqConnection // application/network side connection.
	testAppNetQueues []gmq.GmqQueue    // application/network side queues.
)

var _ gmq.QueueEventHandler = (*brokerRecvHandler)(nil)
var _ gmq.QueueMessageHandler = (*brokerRecvHandler)(nil)

func (e MqEngine) String() string {
	switch e {
	case EngineEMQX:
		return "emqx"
	case EngineRabbitMQ:
		return "rabbitmq"
	}
	return "unknown"
}

func Suite(mqEngine MqEngine) func() {
	return func() {
		Describe(fmt.Sprintf("ApplicationMgr - %s", mqEngine), func() {
			BeforeEach(func() {
				testMqEngine = mqEngine
			})

			It("NewApplicationMgr() with default options", appNewDefault)
			It("NewApplicationMgr() with manual options", appNewManual)
			It("NewApplicationMgr() with wrong options", appNewWrongOpts)
			It("Close()", appClose)
			It("WaitReady() and SubscribeStatus()", appWaitReady)
			It("OnError()", appOnError)

			It("uldata", appUlData(mq.FormatJSON))
			It("uldata in protobuf", appUlData(mq.FormatProtobuf))
			It("uldata with wrong content", appUlDataWrong)
			It("dldata", appDlData(mq.FormatJSON))
			It("dldata in protobuf", appDlData(mq.FormatProtobuf))
			It("dldata with wrong content", appDlDataWrong)
			It("dldata-resp", appDlDataResp(mq.FormatJSON))
			It("dldata-resp in protobuf", appDlDataResp(mq.FormatProtobuf))
			It("dldata-resp with wrong content", appDlDataRespWrong)
			It("dldata-result", appDlDataResult(mq.FormatJSON))
			It("dldata-result in protobuf", appDlDataResult(mq.FormatProtobuf))
			It("dldata-result with wrong content", appDlDataResultWrong)
			It("trace context propagation", appTrace)

			AfterEach(afterEachFn)
		})

		Describe(fmt.Sprintf("NetworkMgr - %s", mqEngine), func() {
			BeforeEach(func() {
				testMqEngine = mqEngine
			})

			It("NewNetworkMgr() with default options", netNewDefault)
			It("NewNetworkMgr() with manual options", netNewManual)
			It("NewNetworkMgr() with wrong options", netNewWrongOpts)
			It("Close()", netClose)
			It("WaitReady() and SubscribeStatus()", netWaitReady)
			It("OnError()", netOnError)

			It("uldata", netUlData(mq.FormatJSON))
			It("uldata in protobuf", netUlData(mq.FormatProtobuf))
			It("uldata with wrong content", netUlDataWrong)
			It("dldata", netDlData(mq.FormatJSON))
			It("dldata in protobuf", netDlData(mq.FormatProtobuf))
			It("dldata with wrong content", netDlDataWrong)
			It("dldata-result", netDlDataResult(mq.FormatJSON))
			It("dldata-result in protobuf", netDlDataResult(mq.FormatProtobuf))
			It("dldata-result with wrong content", netDlDataResultWrong)
			It("ctrl", netCtrl(mq.FormatJSON))
			It("ctrl in protobuf", netCtrl(mq.FormatProtobuf))
			It("ctrl with wrong content", netCtrlWrong)

			AfterEach(afterEachFn)
		})

		Describe("Format", func() {
			It("Format functions", formatFns)
		})
	}
}

func (h *brokerRecvHandler) OnStatus(queue gmq.GmqQueue, status gmq.Status) {}

func (h *brokerRecvHandler) OnError(queue gmq.GmqQueue, err error) {}

func (h *brokerRecvHandler) OnMessage(queue gmq.GmqQueue, message gmq.Message) {
	h.mutex.Lock()
	h.messages = append(h.messages, brokerRecvMsg{
		payload:     message.Payload(),
		contentType: message.ContentType(),
		headers:     message.Headers(),
	})
	h.mutex.Unlock()
	_ = message.Ack()
}

// To get a copy of received messages.
func (h *brokerRecvHandler) received() []brokerRecvMsg {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	return slices.Clone(h.messages)
}

func afterEachFn() {
	for i := range testAppMgrs {
		_ = testAppMgrs[i].Close()
	}
	testAppMgrs = nil

	for i := range testNetMgrs {
		_ = testNetMgrs[i].Close()
	}
	testNetMgrs = nil

	if testMgrConns != nil {
		testMgrConns.ForceClear()
	}
	testMgrConns = mq.NewConnectionPool()

	for i := range testAppNetQueues {
		_ = testAppNetQueues[i].Close()
	}
	testAppNetQueues = nil

	if testAppNetConn != nil {
		_ = testAppNetConn.Close()
	}
	testAppNetConn = nil

	otel.SetTracerProvider(noop.NewTracerProvider())
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator())

	if testMqEngine == EngineRabbitMQ {
		removeRabbitmqQueues()
	}
}

// To create the application/network side connection and wait for connected.
func newConnection(mqEngine MqEngine) gmq.GmqConnection {
	var conn gmq.GmqConnection
	var err error
	switch mqEngine {
	case EngineRabbitMQ:
		conn, err = gmq.NewAmqpConnection(gmq.AmqpConnectionOptions{})
	case EngineEMQX:
		conn, err = gmq.NewMqttConnection(gmq.MqttConnectionOptions{})
	default:
		panic("unsupport mq_engine")
	}
	Expect(err).ShouldNot(HaveOccurred())
	Expect(conn.ConnectAsync(context.Background(), waitTimeout)).ShouldNot(HaveOccurred())
	return conn
}

func connHostUri(mqEngine MqEngine) (*url.URL, error) {
	switch mqEngine {
	case EngineRabbitMQ:
		return url.Parse("amqp://localhost")
	case EngineEMQX:
		return url.Parse("mqtt://localhost")
	default:
		return nil, errors.New("unsupport mq_engine")
	}
}

// To create the broker side queue on `testAppNetConn` and wait for connected. The queue is closed
// after each test. `handler` is used for receivers.
func newBrokerQueue(name string, isRecv bool, handler *brokerRecvHandler) gmq.GmqQueue {
	if testAppNetConn == nil {
		testAppNetConn = newConnection(testMqEngine)
	}

	var queue gmq.GmqQueue
	var err error
	switch conn := testAppNetConn.(type) {
	case *gmq.AmqpConnection:
		queue, err = gmq.NewAmqpQueue(gmq.AmqpQueueOptions{
			Name:     name,
			IsRecv:   isRecv,
			Reliable: true,
			Prefetch: 1,
		}, conn)
	case *gmq.MqttConnection:
		queue, err = gmq.NewMqttQueue(gmq.MqttQueueOptions{
			Name:     name,
			IsRecv:   isRecv,
			Reliable: true,
		}, conn)
	default:
		panic("connection is not AMQP/MQTT")
	}
	Expect(err).ShouldNot(HaveOccurred())
	testAppNetQueues = append(testAppNetQueues, queue)
	if handler != nil {
		queue.SetHandler(handler)
		queue.SetMsgHandler(handler)
	}
	Expect(queue.ConnectAsync(context.Background(), waitTimeout)).ShouldNot(HaveOccurred())
	return queue
}

// To send a message from the broker side queue with the content type.
func brokerSend(queue gmq.GmqQueue, payload []byte, contentType string) {
	err := queue.SendMsg(context.Background(), payload, gmq.MsgProps{ContentType: contentType})
	Expect(err).ShouldNot(HaveOccurred())
}

// To marshal the value to JSON.
func toJSON(value any) []byte {
	payload, err := json.Marshal(value)
	Expect(err).ShouldNot(HaveOccurred())
	return payload
}

// To wait for the condition.
func waitFor(cond func() bool) bool {
	deadline := time.Now().Add(waitTimeout)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(10 * time.Millisecond)
	}
	return cond()
}

// The expected number of received data after NACK the first one. MQTT does not redeliver NACK
// messages.
func expectCountAfterNack(count int) int {
	if testMqEngine == EngineRabbitMQ {
		return count
	}
	return count - 1
}

// To set up the global tracer provider and propagator for testing.
func setupTracing() *sdktrace.TracerProvider {
	provider := sdktrace.NewTracerProvider(sdktrace.WithSampler(sdktrace.AlwaysSample()))
	otel.SetTracerProvider(provider)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	return provider
}

// To get the trace context headers of the span context.
func traceHeaders(ctx context.Context) []gmq.MsgHeader {
	carrier := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, carrier)
	var headers []gmq.MsgHeader
	for k, v := range carrier {
		headers = append(headers, gmq.MsgHeader{Name: k, Value: v})
	}
	return headers
}

// To get the trace ID from the `traceparent` header.
func headerTraceID(headers []gmq.MsgHeader) trace.TraceID {
	carrier := propagation.MapCarrier{}
	for _, h := range headers {
		carrier[h.Name] = h.Value
	}
	ctx := propagation.TraceContext{}.Extract(context.Background(), carrier)
	return trace.SpanContextFromContext(ctx).TraceID()
}

// To create or replace a RabbitMQ queue.
func putRabbitmqQueue(name, body string) {
	uri := fmt.Sprintf("%s/queues/%%2f/%s", rabbitmqAPI, url.PathEscape(name))
	req, err := http.NewRequest(http.MethodPut, uri, bytes.NewBufferString(body))
	Expect(err).ShouldNot(HaveOccurred())
	req.Header.Set("Content-Type", "application/json")
	res, err := http.DefaultClient.Do(req)
	Expect(err).ShouldNot(HaveOccurred())
	defer res.Body.Close()
	Expect(res.StatusCode).Should(BeNumerically("<", 300))
}

func removeRabbitmqQueues() {
	baseUrl := rabbitmqAPI + "/queues/%2f"

	res, err := http.Get(baseUrl)
	Expect(err).ShouldNot(HaveOccurred())
	defer res.Body.Close()
	Expect(res.StatusCode).Should(Equal(http.StatusOK))
	bodyBytes, err := io.ReadAll(res.Body)
	Expect(err).ShouldNot(HaveOccurred())
	var queues []struct {
		Name string `json:"name"`
	}
	err = json.Unmarshal(bodyBytes, &queues)
	Expect(err).ShouldNot(HaveOccurred())

	for _, queue := range queues {
		req, err := http.NewRequest(http.MethodDelete, baseUrl+"/"+url.PathEscape(queue.Name), nil)
		Expect(err).ShouldNot(HaveOccurred())
		res, err := http.DefaultClient.Do(req)
		Expect(err).ShouldNot(HaveOccurred())
		res.Body.Close()
	}
}

// Test `Format` functions.
func formatFns() {
	Expect(mq.FormatJSON.String()).Should(Equal("json"))
	Expect(mq.FormatProtobuf.String()).Should(Equal("protobuf"))
	Expect(mq.Format(-1).String()).Should(Equal("unknown"))

	f, err := mq.ParseFormat("protobuf")
	Expect(err).ShouldNot(HaveOccurred())
	Expect(f).Should(Equal(mq.FormatProtobuf))
	f, err = mq.ParseFormat("json")
	Expect(err).ShouldNot(HaveOccurred())
	Expect(f).Should(Equal(mq.FormatJSON))
	_, err = mq.ParseFormat("xml")
	Expect(err).Should(HaveOccurred())

	Expect(mq.FormatJSON.ContentType()).Should(BeEmpty())
	Expect(mq.FormatProtobuf.ContentType()).Should(Equal(mq.ContentTypeProtobuf))

	for ct, expect := range map[string]mq.Format{
		"":                     mq.FormatJSON,
		mq.ContentTypeJSON:     mq.FormatJSON,
		mq.ContentTypeProtobuf: mq.FormatProtobuf,
		"application/protobuf": mq.FormatProtobuf,
	} {
		f, ok := mq.FormatFromContentType(ct)
		Expect(ok).Should(BeTrue())
		Expect(f).Should(Equal(expect))
	}
	_, ok := mq.FormatFromContentType("text/plain")
	Expect(ok).Should(BeFalse())

	// JSON of options.
	var opts mq.Options
	Expect(json.Unmarshal([]byte(`{"id":"id","format":"protobuf"}`), &opts)).ShouldNot(HaveOccurred())
	Expect(opts.Format).Should(Equal(mq.FormatProtobuf))
	Expect(json.Unmarshal([]byte(`{"format":"xml"}`), &opts)).Should(HaveOccurred())
	b, err := json.Marshal(mq.Options{Format: mq.FormatProtobuf})
	Expect(err).ShouldNot(HaveOccurred())
	Expect(string(b)).Should(ContainSubstring(`"format":"protobuf"`))
	_, err = json.Marshal(mq.Options{Format: mq.Format(9)})
	Expect(err).Should(HaveOccurred())

	Expect(mq.NotReady.String()).Should(Equal("not ready"))
	Expect(mq.Ready.String()).Should(Equal("ready"))
	Expect(mq.MgrStatus(9).String()).Should(Equal("unknown"))
}
