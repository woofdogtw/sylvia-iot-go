package mq

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/url"
	"slices"
	"sync"
	"time"

	. "github.com/onsi/gomega"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"

	gmq "github.com/woofdogtw/sylvia-iot-go/general-mq"

	"github.com/woofdogtw/sylvia-iot-go/sdk/mq"
	"github.com/woofdogtw/sylvia-iot-go/sdk/mq/msg"
)

type appTestHandler struct {
	mutex              sync.Mutex
	statusChanged      bool
	errors             []error
	recvUlData         []mq.AppUlData
	recvDlDataResp     []mq.AppDlDataResp
	recvDlDataResult   []mq.AppDlDataResult
	recvTraceIDs       []trace.TraceID
	isUlDataRecv       bool
	isDlDataRespRecv   bool
	isDlDataResultRecv bool
}

const (
	appQueuePrefix = "broker.application.unit_code.code_application."
)

var _ mq.AppMgrEventHandler = (*appTestHandler)(nil)

func (h *appTestHandler) OnError(mgr *mq.ApplicationMgr, err error) {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	h.errors = append(h.errors, err)
}

func (h *appTestHandler) OnStatusChange(mgr *mq.ApplicationMgr, status mq.MgrStatus) {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	h.statusChanged = true
}

func (h *appTestHandler) OnUlData(ctx context.Context, mgr *mq.ApplicationMgr,
	data *mq.AppUlData) error {
	h.mutex.Lock()
	defer h.mutex.Unlock()

	if !h.isUlDataRecv {
		h.isUlDataRecv = true
		return errors.New("") // test AMQP NACK.
	}

	h.recvUlData = append(h.recvUlData, *data)
	h.recvTraceIDs = append(h.recvTraceIDs, trace.SpanContextFromContext(ctx).TraceID())
	return nil
}

func (h *appTestHandler) OnDlDataResp(ctx context.Context, mgr *mq.ApplicationMgr,
	data *mq.AppDlDataResp) error {
	h.mutex.Lock()
	defer h.mutex.Unlock()

	if !h.isDlDataRespRecv {
		h.isDlDataRespRecv = true
		return errors.New("") // test AMQP NACK.
	}

	h.recvDlDataResp = append(h.recvDlDataResp, *data)
	return nil
}

func (h *appTestHandler) OnDlDataResult(ctx context.Context, mgr *mq.ApplicationMgr,
	data *mq.AppDlDataResult) error {
	h.mutex.Lock()
	defer h.mutex.Unlock()

	if !h.isDlDataResultRecv {
		h.isDlDataResultRecv = true
		return errors.New("") // test AMQP NACK.
	}

	h.recvDlDataResult = append(h.recvDlDataResult, *data)
	return nil
}

func (h *appTestHandler) getStatusChanged() bool {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	return h.statusChanged
}

func (h *appTestHandler) getErrors() []error {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	return slices.Clone(h.errors)
}

func (h *appTestHandler) getUlData() []mq.AppUlData {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	return slices.Clone(h.recvUlData)
}

func (h *appTestHandler) getDlDataResp() []mq.AppDlDataResp {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	return slices.Clone(h.recvDlDataResp)
}

func (h *appTestHandler) getDlDataResult() []mq.AppDlDataResult {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	return slices.Clone(h.recvDlDataResult)
}

func (h *appTestHandler) getTraceIDs() []trace.TraceID {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	return slices.Clone(h.recvTraceIDs)
}

// The default options for tests.
func appOpts() mq.Options {
	return mq.Options{
		UnitID:       "unit_id",
		UnitCode:     "unit_code",
		ID:           "id_application",
		Name:         "code_application",
		SharedPrefix: mqttSharedPrefix,
	}
}

// To create a manager with the shared connection pool and wait for ready.
func newAppMgr(opts mq.Options, handler *appTestHandler) *mq.ApplicationMgr {
	hostUri, err := connHostUri(testMqEngine)
	Expect(err).ShouldNot(HaveOccurred())
	mgr, err := mq.NewApplicationMgr(testMgrConns, *hostUri, opts, handler)
	Expect(err).ShouldNot(HaveOccurred())
	testAppMgrs = append(testAppMgrs, mgr)
	Expect(mgr.WaitReady(context.Background(), waitTimeout)).ShouldNot(HaveOccurred())
	return mgr
}

// Test new managers with default options.
func appNewDefault() {
	connPool := mq.NewConnectionPool()
	defer connPool.ForceClear()
	hostUri, err := connHostUri(testMqEngine)
	Expect(err).ShouldNot(HaveOccurred())
	handler := &appTestHandler{}

	mgr, err := mq.NewApplicationMgr(connPool, *hostUri, appOpts(), handler)
	Expect(err).ShouldNot(HaveOccurred())
	testAppMgrs = append(testAppMgrs, mgr)

	Expect(mgr.UnitID()).Should(Equal("unit_id"))
	Expect(mgr.UnitCode()).Should(Equal("unit_code"))
	Expect(mgr.ID()).Should(Equal("id_application"))
	Expect(mgr.Name()).Should(Equal("code_application"))

	Expect(waitFor(handler.getStatusChanged)).Should(BeTrue())
	status := mgr.Status()
	mqStatus := mgr.MqStatus()
	Expect(status).Should(Equal(mq.Ready))
	Expect(mqStatus.UlData).Should(Equal(gmq.Connected))
	Expect(mqStatus.DlData).Should(Equal(gmq.Connected))
	Expect(mqStatus.DlDataResp).Should(Equal(gmq.Connected))
	Expect(mqStatus.DlDataResult).Should(Equal(gmq.Connected))
	Expect(mqStatus.Ctrl).Should(Equal(gmq.Closed))
}

// Test new managers with manual options.
func appNewManual() {
	connPool := mq.NewConnectionPool()
	defer connPool.ForceClear()
	hostUri, err := connHostUri(testMqEngine)
	Expect(err).ShouldNot(HaveOccurred())
	handler := &appTestHandler{}

	opts := appOpts()
	opts.Prefetch = 1
	opts.Persistent = true
	opts.Format = mq.FormatProtobuf
	mgr, err := mq.NewApplicationMgr(connPool, *hostUri, opts, handler)
	Expect(err).ShouldNot(HaveOccurred())
	testAppMgrs = append(testAppMgrs, mgr)
	Expect(mgr.WaitReady(context.Background(), waitTimeout)).ShouldNot(HaveOccurred())

	// Managers with different prefetch values use different MQTT connections.
	opts.Name = "code_application2"
	opts.Prefetch = 2
	opts.Persistent = false
	mgr2, err := mq.NewApplicationMgr(connPool, *hostUri, opts, handler)
	Expect(err).ShouldNot(HaveOccurred())
	Expect(mgr2.WaitReady(context.Background(), waitTimeout)).ShouldNot(HaveOccurred())
	Expect(mgr2.Close()).ShouldNot(HaveOccurred())
	Expect(mgr.Status()).Should(Equal(mq.Ready))
}

// Test new managers with wrong options.
func appNewWrongOpts() {
	connPool := mq.NewConnectionPool()
	defer connPool.ForceClear()
	hostUri, err := connHostUri(testMqEngine)
	Expect(err).ShouldNot(HaveOccurred())
	handler := &appTestHandler{}

	_, err = mq.NewApplicationMgr(nil, *hostUri, appOpts(), handler)
	Expect(err).Should(HaveOccurred())

	for _, opts := range []mq.Options{
		{},
		{UnitCode: "unit_code"},
		{UnitID: "unit_id"},
		{UnitID: "unit_id", UnitCode: "unit_code"},
		{UnitID: "unit_id", UnitCode: "unit_code", ID: "id_application"},
	} {
		_, err = mq.NewApplicationMgr(connPool, *hostUri, opts, handler)
		Expect(err).Should(HaveOccurred())
	}

	wrongUri, err := url.Parse("http://localhost")
	Expect(err).ShouldNot(HaveOccurred())
	_, err = mq.NewApplicationMgr(connPool, *wrongUri, appOpts(), handler)
	Expect(err).Should(HaveOccurred())
}

// Test `Close()`.
func appClose() {
	connPool := mq.NewConnectionPool()
	hostUri, err := connHostUri(testMqEngine)
	Expect(err).ShouldNot(HaveOccurred())
	handler := &appTestHandler{}

	mgr, err := mq.NewApplicationMgr(connPool, *hostUri, appOpts(), handler)
	Expect(err).ShouldNot(HaveOccurred())

	err = mgr.Close()
	Expect(err).ShouldNot(HaveOccurred())
}

// Test `WaitReady()` and `SubscribeStatus()`.
func appWaitReady() {
	hostUri, err := connHostUri(testMqEngine)
	Expect(err).ShouldNot(HaveOccurred())
	handler := &appTestHandler{}

	mgr, err := mq.NewApplicationMgr(testMgrConns, *hostUri, appOpts(), handler)
	Expect(err).ShouldNot(HaveOccurred())
	testAppMgrs = append(testAppMgrs, mgr)
	ch, unsub := mgr.SubscribeStatus()
	Expect(mgr.WaitReady(context.Background(), waitTimeout)).ShouldNot(HaveOccurred())
	Expect(waitFor(func() bool {
		select {
		case s := <-ch:
			return s == mq.Ready
		default:
			return false
		}
	})).Should(BeTrue())
	unsub()
	Expect(mgr.WaitReady(context.Background(), 0)).ShouldNot(HaveOccurred())

	// Not connected brokers.
	wrongUri := *hostUri
	wrongUri.Host = "localhost:1"
	mgr, err = mq.NewApplicationMgr(testMgrConns, wrongUri, appOpts(), handler)
	Expect(err).ShouldNot(HaveOccurred())
	testAppMgrs = append(testAppMgrs, mgr)
	Expect(mgr.Status()).Should(Equal(mq.NotReady))
	err = mgr.WaitReady(context.Background(), 100*time.Millisecond)
	Expect(errors.Is(err, gmq.ConnectTimeout)).Should(BeTrue())
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err = mgr.WaitReady(ctx, time.Second)
	Expect(errors.Is(err, context.Canceled)).Should(BeTrue())
}

// Test `OnError()` with a queue declaration error of RabbitMQ.
func appOnError() {
	if testMqEngine != EngineRabbitMQ {
		return
	}

	// Create a queue with different arguments to make the declaration of the manager fail.
	putRabbitmqQueue(appQueuePrefix+"uldata", `{"durable":true,"arguments":{"x-max-length":10}}`)

	hostUri, err := connHostUri(testMqEngine)
	Expect(err).ShouldNot(HaveOccurred())
	handler := &appTestHandler{}
	mgr, err := mq.NewApplicationMgr(testMgrConns, *hostUri, appOpts(), handler)
	Expect(err).ShouldNot(HaveOccurred())
	testAppMgrs = append(testAppMgrs, mgr)

	Expect(waitFor(func() bool { return len(handler.getErrors()) > 0 })).Should(BeTrue())
	Expect(mgr.Status()).Should(Equal(mq.NotReady))
}

// Test receiving uldata.
func appUlData(format mq.Format) func() {
	return func() {
		handler := &appTestHandler{}
		mgr := newAppMgr(appOpts(), handler)
		queue := newBrokerQueue(appQueuePrefix+"uldata", false, nil)

		now := time.Now().UTC()
		type testData struct {
			dataID    string
			time      time.Time
			pub       time.Time
			isPublic  bool
			data      []byte
			extension map[string]any
		}
		datas := []testData{
			{"1", now, now.Add(time.Millisecond), true, []byte{1}, nil},
			{"2", now.Add(time.Millisecond), now.Add(2 * time.Millisecond), false, []byte{2},
				map[string]any{"key": "value"}},
			{"3", now.Add(2 * time.Millisecond), now.Add(3 * time.Millisecond), true, []byte{}, nil},
		}
		for _, d := range datas {
			var payload []byte
			switch format {
			case mq.FormatProtobuf:
				var ext []byte
				if d.extension != nil {
					ext = toJSON(d.extension)
				}
				var err error
				payload, err = proto.Marshal(&msg.ApplicationUlData{
					DataId:      d.dataID,
					Time:        d.time.UnixMilli(),
					Pub:         d.pub.UnixMilli(),
					DeviceId:    "device_id" + d.dataID,
					NetworkId:   "network_id" + d.dataID,
					NetworkCode: "network_code" + d.dataID,
					NetworkAddr: "network_addr" + d.dataID,
					IsPublic:    d.isPublic,
					Profile:     "profile",
					Data:        d.data,
					Extension:   ext,
				})
				Expect(err).ShouldNot(HaveOccurred())
			default:
				data := map[string]any{
					"dataId":      d.dataID,
					"time":        d.time.Format(timeFormat),
					"pub":         d.pub.Format(timeFormat),
					"deviceId":    "device_id" + d.dataID,
					"networkId":   "network_id" + d.dataID,
					"networkCode": "network_code" + d.dataID,
					"networkAddr": "network_addr" + d.dataID,
					"isPublic":    d.isPublic,
					"profile":     "profile",
					"data":        hex.EncodeToString(d.data),
				}
				if d.extension != nil {
					data["extension"] = d.extension
				}
				payload = toJSON(data)
			}
			brokerSend(queue, payload, format.ContentType())
		}

		expectCount := expectCountAfterNack(len(datas))
		Expect(waitFor(func() bool { return len(handler.getUlData()) >= expectCount })).
			Should(BeTrue())
		for _, data := range handler.getUlData() {
			idx := slices.IndexFunc(datas, func(d testData) bool { return d.dataID == data.DataID })
			Expect(idx).ShouldNot(Equal(-1), "receive wrong data "+data.DataID)
			if idx == 0 {
				Expect(testMqEngine).Should(Equal(EngineRabbitMQ))
			}
			d := datas[idx]
			Expect(data.Time.UnixMilli()).Should(Equal(d.time.UnixMilli()))
			Expect(data.Pub.UnixMilli()).Should(Equal(d.pub.UnixMilli()))
			Expect(data.Time.Location()).Should(Equal(time.UTC))
			Expect(data.DeviceID).Should(Equal("device_id" + d.dataID))
			Expect(data.NetworkID).Should(Equal("network_id" + d.dataID))
			Expect(data.NetworkCode).Should(Equal("network_code" + d.dataID))
			Expect(data.NetworkAddr).Should(Equal("network_addr" + d.dataID))
			Expect(data.IsPublic).Should(Equal(d.isPublic))
			Expect(hex.EncodeToString(data.Data)).Should(Equal(hex.EncodeToString(d.data)))
			if d.extension == nil {
				Expect(data.Extension).Should(BeNil())
			} else {
				Expect(data.Extension).Should(Equal(d.extension))
			}
		}
		Expect(mgr.Status()).Should(Equal(mq.Ready))
	}
}

// Test receiving uldata with wrong content.
func appUlDataWrong() {
	handler := &appTestHandler{}
	newAppMgr(appOpts(), handler)
	queue := newBrokerQueue(appQueuePrefix+"uldata", false, nil)

	brokerSend(queue, []byte("{"), "")
	now := time.Now().UTC()
	data := map[string]any{
		"dataId":      "1",
		"time":        "2022-20-29T11:45:00.000Z",
		"pub":         now.Format(timeFormat),
		"deviceId":    "device_id1",
		"networkId":   "network_id1",
		"networkCode": "network_code1",
		"networkAddr": "network_addr1",
		"isPublic":    true,
		"data":        "01",
	}
	brokerSend(queue, toJSON(data), "")
	data["time"] = now.Format(timeFormat)
	data["pub"] = "2022-20-29T11:45:00.000Z"
	brokerSend(queue, toJSON(data), mq.ContentTypeJSON)
	data["pub"] = now.Format(timeFormat)
	data["data"] = "gg"
	brokerSend(queue, toJSON(data), "")
	data["data"] = "01"
	brokerSend(queue, toJSON(data), "text/plain")
	brokerSend(queue, []byte{0xff, 0xff}, mq.ContentTypeProtobuf)
	payload, err := proto.Marshal(&msg.ApplicationUlData{DataId: "1", Extension: []byte("[]")})
	Expect(err).ShouldNot(HaveOccurred())
	brokerSend(queue, payload, mq.ContentTypeProtobuf)
	payload, err = proto.Marshal(&msg.ApplicationUlData{DataId: "1", Extension: []byte("{")})
	Expect(err).ShouldNot(HaveOccurred())
	brokerSend(queue, payload, mq.ContentTypeProtobuf)

	time.Sleep(1 * time.Second)
	Expect(handler.getUlData()).Should(BeEmpty())
}

// Test generating dldata.
func appDlData(format mq.Format) func() {
	return func() {
		handler := &appTestHandler{}
		opts := appOpts()
		opts.Format = format
		mgr := newAppMgr(opts, handler)
		dlHandler := &brokerRecvHandler{}
		newBrokerQueue(appQueuePrefix+"dldata", true, dlHandler)

		data1 := mq.AppDlData{
			CorrelationID: "1",
			DeviceID:      "device1",
			Data:          []byte{1},
			Extension:     map[string]any{"key": "value"},
		}
		Expect(mgr.SendDlData(context.Background(), data1)).ShouldNot(HaveOccurred())
		data2 := mq.AppDlData{
			CorrelationID: "2",
			NetworkCode:   "code",
			NetworkAddr:   "addr2",
			Data:          []byte{2},
		}
		Expect(mgr.SendDlData(context.Background(), data2)).ShouldNot(HaveOccurred())

		Expect(waitFor(func() bool { return len(dlHandler.received()) >= 2 })).Should(BeTrue())
		for _, m := range dlHandler.received() {
			Expect(m.contentType).Should(Equal(format.ContentType()))
			var data mq.AppDlData
			switch format {
			case mq.FormatProtobuf:
				var d msg.ApplicationDlData
				Expect(proto.Unmarshal(m.payload, &d)).ShouldNot(HaveOccurred())
				data = mq.AppDlData{
					CorrelationID: d.CorrelationId,
					DeviceID:      d.GetDeviceId(),
					NetworkCode:   d.GetNetworkCode(),
					NetworkAddr:   d.GetNetworkAddr(),
					Data:          d.Data,
				}
				if d.Extension != nil {
					Expect(json.Unmarshal(d.Extension, &data.Extension)).ShouldNot(HaveOccurred())
				}
				if d.CorrelationId == "1" {
					Expect(d.NetworkCode).Should(BeNil())
					Expect(d.NetworkAddr).Should(BeNil())
				} else {
					Expect(d.DeviceId).Should(BeNil())
					Expect(d.Extension).Should(BeNil())
				}
			default:
				var d map[string]any
				Expect(json.Unmarshal(m.payload, &d)).ShouldNot(HaveOccurred())
				data.CorrelationID, _ = d["correlationId"].(string)
				data.DeviceID, _ = d["deviceId"].(string)
				data.NetworkCode, _ = d["networkCode"].(string)
				data.NetworkAddr, _ = d["networkAddr"].(string)
				hexData, _ := d["data"].(string)
				b, err := hex.DecodeString(hexData)
				Expect(err).ShouldNot(HaveOccurred())
				data.Data = b
				data.Extension, _ = d["extension"].(map[string]any)
				if data.CorrelationID == "1" {
					Expect(d).ShouldNot(HaveKey("networkCode"))
					Expect(d).ShouldNot(HaveKey("networkAddr"))
				} else {
					Expect(d).ShouldNot(HaveKey("deviceId"))
					Expect(d).ShouldNot(HaveKey("extension"))
				}
			}
			switch data.CorrelationID {
			case "1":
				Expect(data).Should(Equal(data1))
			case "2":
				Expect(data).Should(Equal(data2))
			default:
				panic("receive wrong data " + data.CorrelationID)
			}
		}
	}
}

// Test sending dldata with wrong content.
func appDlDataWrong() {
	handler := &appTestHandler{}
	mgr := newAppMgr(appOpts(), handler)

	data := mq.AppDlData{
		DeviceID: "device",
		Data:     []byte{0},
	}
	Expect(mgr.SendDlData(context.Background(), data)).Should(HaveOccurred())
	data.CorrelationID = "1"
	data.DeviceID = ""
	Expect(mgr.SendDlData(context.Background(), data)).Should(HaveOccurred())
	data.NetworkCode = "code"
	Expect(mgr.SendDlData(context.Background(), data)).Should(HaveOccurred())
	data.NetworkCode = ""
	data.NetworkAddr = "addr"
	Expect(mgr.SendDlData(context.Background(), data)).Should(HaveOccurred())
	data.Extension = map[string]any{"key": func() {}}
	data.NetworkCode = "code"
	Expect(mgr.SendDlData(context.Background(), data)).Should(HaveOccurred())

	// MQTT checks the packet size before sending.
	if testMqEngine == EngineEMQX {
		data.Extension = nil
		data.Data = make([]byte, 1024*1024)
		err := mgr.SendDlData(context.Background(), data)
		Expect(errors.Is(err, gmq.PacketTooLarge)).Should(BeTrue())
	}
}

// Test receiving dldata-resp.
func appDlDataResp(format mq.Format) func() {
	return func() {
		handler := &appTestHandler{}
		newAppMgr(appOpts(), handler)
		queue := newBrokerQueue(appQueuePrefix+"dldata-resp", false, nil)

		datas := []mq.AppDlDataResp{
			{CorrelationID: "1", DataID: "data_id1"},
			{CorrelationID: "2", DataID: "data_id2"},
			{CorrelationID: "3", Error: "error3", Message: "message3"},
		}
		for _, d := range datas {
			var payload []byte
			switch format {
			case mq.FormatProtobuf:
				var err error
				payload, err = proto.Marshal(&msg.ApplicationDlDataResp{
					CorrelationId: d.CorrelationID,
					DataId:        optString(d.DataID),
					Error:         optString(d.Error),
					Message:       optString(d.Message),
				})
				Expect(err).ShouldNot(HaveOccurred())
			default:
				payload = toJSON(d)
			}
			brokerSend(queue, payload, format.ContentType())
		}

		expectCount := expectCountAfterNack(len(datas))
		Expect(waitFor(func() bool { return len(handler.getDlDataResp()) >= expectCount })).
			Should(BeTrue())
		for _, data := range handler.getDlDataResp() {
			idx := slices.IndexFunc(datas, func(d mq.AppDlDataResp) bool {
				return d.CorrelationID == data.CorrelationID
			})
			Expect(idx).ShouldNot(Equal(-1), "receive wrong data "+data.CorrelationID)
			Expect(data).Should(Equal(datas[idx]))
		}
	}
}

// Test receiving dldata-resp with wrong content.
func appDlDataRespWrong() {
	handler := &appTestHandler{}
	newAppMgr(appOpts(), handler)
	queue := newBrokerQueue(appQueuePrefix+"dldata-resp", false, nil)

	brokerSend(queue, []byte("{"), "")
	brokerSend(queue, toJSON(map[string]any{"correlationId": 1}), "")
	brokerSend(queue, toJSON(mq.AppDlDataResp{CorrelationID: "1"}), "text/plain")
	brokerSend(queue, []byte{0xff, 0xff}, mq.ContentTypeProtobuf)

	time.Sleep(1 * time.Second)
	Expect(handler.getDlDataResp()).Should(BeEmpty())
}

// Test receiving dldata-result.
func appDlDataResult(format mq.Format) func() {
	return func() {
		handler := &appTestHandler{}
		newAppMgr(appOpts(), handler)
		queue := newBrokerQueue(appQueuePrefix+"dldata-result", false, nil)

		datas := []mq.AppDlDataResult{
			{DataID: "1", Status: -1},
			{DataID: "2", Status: 0},
			{DataID: "3", Status: 1, Message: "error"},
		}
		for _, d := range datas {
			var payload []byte
			switch format {
			case mq.FormatProtobuf:
				var err error
				payload, err = proto.Marshal(&msg.DlDataResult{
					DataId:  d.DataID,
					Status:  int32(d.Status),
					Message: optString(d.Message),
				})
				Expect(err).ShouldNot(HaveOccurred())
			default:
				payload = toJSON(d)
			}
			brokerSend(queue, payload, format.ContentType())
		}

		expectCount := expectCountAfterNack(len(datas))
		Expect(waitFor(func() bool { return len(handler.getDlDataResult()) >= expectCount })).
			Should(BeTrue())
		for _, data := range handler.getDlDataResult() {
			idx := slices.IndexFunc(datas, func(d mq.AppDlDataResult) bool {
				return d.DataID == data.DataID
			})
			Expect(idx).ShouldNot(Equal(-1), "receive wrong data "+data.DataID)
			Expect(data).Should(Equal(datas[idx]))
		}
	}
}

// Test receiving dldata-result with wrong content.
func appDlDataResultWrong() {
	handler := &appTestHandler{}
	newAppMgr(appOpts(), handler)
	queue := newBrokerQueue(appQueuePrefix+"dldata-result", false, nil)

	brokerSend(queue, []byte("{"), "")
	brokerSend(queue, toJSON(map[string]any{"dataId": "1", "status": "1"}), "")
	brokerSend(queue, toJSON(mq.AppDlDataResult{DataID: "1"}), "text/plain")
	brokerSend(queue, []byte{0xff, 0xff}, mq.ContentTypeProtobuf)

	time.Sleep(1 * time.Second)
	Expect(handler.getDlDataResult()).Should(BeEmpty())
}

// Test the trace context propagation of sending and receiving data.
func appTrace() {
	provider := setupTracing()
	tracer := provider.Tracer("test")

	handler := &appTestHandler{}
	handler.isUlDataRecv = true // not to NACK.
	mgr := newAppMgr(appOpts(), handler)
	ulQueue := newBrokerQueue(appQueuePrefix+"uldata", false, nil)
	dlHandler := &brokerRecvHandler{}
	newBrokerQueue(appQueuePrefix+"dldata", true, dlHandler)

	// Receive data with the trace context.
	ctx, span := tracer.Start(context.Background(), "send-uldata")
	now := time.Now().UTC().Format(timeFormat)
	payload := toJSON(map[string]any{
		"dataId": "1", "time": now, "pub": now, "deviceId": "device_id1", "networkId": "id",
		"networkCode": "code", "networkAddr": "addr", "isPublic": true, "data": "01",
	})
	err := ulQueue.SendMsg(context.Background(), payload, gmq.MsgProps{Headers: traceHeaders(ctx)})
	Expect(err).ShouldNot(HaveOccurred())
	span.End()
	Expect(waitFor(func() bool { return len(handler.getTraceIDs()) >= 1 })).Should(BeTrue())
	Expect(handler.getTraceIDs()[0]).Should(Equal(span.SpanContext().TraceID()))

	// Send data with the trace context.
	ctx, span = tracer.Start(context.Background(), "send-dldata")
	data := mq.AppDlData{CorrelationID: "1", DeviceID: "device1", Data: []byte{1}}
	Expect(mgr.SendDlData(ctx, data)).ShouldNot(HaveOccurred())
	span.End()
	Expect(waitFor(func() bool { return len(dlHandler.received()) >= 1 })).Should(BeTrue())
	Expect(headerTraceID(dlHandler.received()[0].headers)).Should(Equal(span.SpanContext().TraceID()))

	// Send data without the trace context.
	data.CorrelationID = "2"
	Expect(mgr.SendDlData(context.Background(), data)).ShouldNot(HaveOccurred())
	Expect(waitFor(func() bool { return len(dlHandler.received()) >= 2 })).Should(BeTrue())
	Expect(dlHandler.received()[1].headers).Should(BeEmpty())
}

// To pointer of the non-empty string.
func optString(value string) *string {
	if value == "" {
		return nil
	}
	return &value
}
