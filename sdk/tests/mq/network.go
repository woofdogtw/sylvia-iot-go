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
	"google.golang.org/protobuf/proto"

	gmq "github.com/woofdogtw/sylvia-iot-go/general-mq"

	"github.com/woofdogtw/sylvia-iot-go/sdk/mq"
	"github.com/woofdogtw/sylvia-iot-go/sdk/mq/msg"
)

type netTestHandler struct {
	mutex         sync.Mutex
	statusChanged bool
	errors        []error
	recvDlData    []mq.NetDlData
	recvCtrl      []netTestCtrl
	isDlDataRecv  bool
	// Received control operations to NACK the first one of each operation.
	ctrlOps map[string]bool
}

// The received control message.
type netTestCtrl struct {
	operation string
	time      time.Time
	new       any
}

const (
	netQueuePrefix = "broker.network.unit_code.code_network."
)

var _ mq.NetMgrEventHandler = (*netTestHandler)(nil)

func (h *netTestHandler) OnError(mgr *mq.NetworkMgr, err error) {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	h.errors = append(h.errors, err)
}

func (h *netTestHandler) OnStatusChange(mgr *mq.NetworkMgr, status mq.MgrStatus) {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	h.statusChanged = true
}

func (h *netTestHandler) OnDlData(ctx context.Context, mgr *mq.NetworkMgr,
	data *mq.NetDlData) error {
	h.mutex.Lock()
	defer h.mutex.Unlock()

	if !h.isDlDataRecv {
		h.isDlDataRecv = true
		return errors.New("") // test AMQP NACK.
	}

	h.recvDlData = append(h.recvDlData, *data)
	return nil
}

func (h *netTestHandler) OnCtrlAddDevice(ctx context.Context, mgr *mq.NetworkMgr, t time.Time,
	new *mq.NetCtrlAddDevice) error {
	return h.onCtrl("add-device", t, *new)
}

func (h *netTestHandler) OnCtrlAddDeviceBulk(ctx context.Context, mgr *mq.NetworkMgr,
	t time.Time, new *mq.NetCtrlAddDeviceBulk) error {
	return h.onCtrl("add-device-bulk", t, *new)
}

func (h *netTestHandler) OnCtrlAddDeviceRange(ctx context.Context, mgr *mq.NetworkMgr,
	t time.Time, new *mq.NetCtrlAddDeviceRange) error {
	return h.onCtrl("add-device-range", t, *new)
}

func (h *netTestHandler) OnCtrlDelDevice(ctx context.Context, mgr *mq.NetworkMgr, t time.Time,
	new *mq.NetCtrlDelDevice) error {
	return h.onCtrl("del-device", t, *new)
}

func (h *netTestHandler) OnCtrlDelDeviceBulk(ctx context.Context, mgr *mq.NetworkMgr,
	t time.Time, new *mq.NetCtrlDelDeviceBulk) error {
	return h.onCtrl("del-device-bulk", t, *new)
}

func (h *netTestHandler) OnCtrlDelDeviceRange(ctx context.Context, mgr *mq.NetworkMgr,
	t time.Time, new *mq.NetCtrlDelDeviceRange) error {
	return h.onCtrl("del-device-range", t, *new)
}

// To record the control message. The first message of each operation is NACK.
func (h *netTestHandler) onCtrl(operation string, t time.Time, new any) error {
	h.mutex.Lock()
	defer h.mutex.Unlock()

	if h.ctrlOps == nil {
		h.ctrlOps = map[string]bool{}
	}
	if !h.ctrlOps[operation] {
		h.ctrlOps[operation] = true
		return errors.New("") // test AMQP NACK.
	}
	h.recvCtrl = append(h.recvCtrl, netTestCtrl{operation: operation, time: t, new: new})
	return nil
}

func (h *netTestHandler) getStatusChanged() bool {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	return h.statusChanged
}

func (h *netTestHandler) getErrors() []error {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	return slices.Clone(h.errors)
}

func (h *netTestHandler) getDlData() []mq.NetDlData {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	return slices.Clone(h.recvDlData)
}

func (h *netTestHandler) getCtrl() []netTestCtrl {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	return slices.Clone(h.recvCtrl)
}

// The default options for tests.
func netOpts() mq.Options {
	return mq.Options{
		UnitID:       "unit_id",
		UnitCode:     "unit_code",
		ID:           "id_network",
		Name:         "code_network",
		SharedPrefix: mqttSharedPrefix,
	}
}

// To create a manager with the shared connection pool and wait for ready.
func newNetMgr(opts mq.Options, handler *netTestHandler) *mq.NetworkMgr {
	hostUri, err := connHostUri(testMqEngine)
	Expect(err).ShouldNot(HaveOccurred())
	mgr, err := mq.NewNetworkMgr(testMgrConns, *hostUri, opts, handler)
	Expect(err).ShouldNot(HaveOccurred())
	testNetMgrs = append(testNetMgrs, mgr)
	Expect(mgr.WaitReady(context.Background(), waitTimeout)).ShouldNot(HaveOccurred())
	return mgr
}

// Test new managers with default options.
func netNewDefault() {
	connPool := mq.NewConnectionPool()
	defer connPool.ForceClear()
	hostUri, err := connHostUri(testMqEngine)
	Expect(err).ShouldNot(HaveOccurred())
	handler := &netTestHandler{}

	mgr, err := mq.NewNetworkMgr(connPool, *hostUri, netOpts(), handler)
	Expect(err).ShouldNot(HaveOccurred())
	testNetMgrs = append(testNetMgrs, mgr)

	Expect(mgr.UnitID()).Should(Equal("unit_id"))
	Expect(mgr.UnitCode()).Should(Equal("unit_code"))
	Expect(mgr.ID()).Should(Equal("id_network"))
	Expect(mgr.Name()).Should(Equal("code_network"))

	Expect(waitFor(handler.getStatusChanged)).Should(BeTrue())
	status := mgr.Status()
	mqStatus := mgr.MqStatus()
	Expect(status).Should(Equal(mq.Ready))
	Expect(mqStatus.UlData).Should(Equal(gmq.Connected))
	Expect(mqStatus.DlData).Should(Equal(gmq.Connected))
	Expect(mqStatus.DlDataResp).Should(Equal(gmq.Closed))
	Expect(mqStatus.DlDataResult).Should(Equal(gmq.Connected))
	Expect(mqStatus.Ctrl).Should(Equal(gmq.Connected))

	// Public network.
	opts := netOpts()
	opts.UnitID = ""
	opts.UnitCode = ""
	mgr, err = mq.NewNetworkMgr(connPool, *hostUri, opts, handler)
	Expect(err).ShouldNot(HaveOccurred())
	testNetMgrs = append(testNetMgrs, mgr)
	Expect(mgr.WaitReady(context.Background(), waitTimeout)).ShouldNot(HaveOccurred())
}

// Test new managers with manual options.
func netNewManual() {
	connPool := mq.NewConnectionPool()
	defer connPool.ForceClear()
	hostUri, err := connHostUri(testMqEngine)
	Expect(err).ShouldNot(HaveOccurred())
	handler := &netTestHandler{}

	opts := netOpts()
	opts.Prefetch = 1
	opts.Persistent = true
	opts.Format = mq.FormatProtobuf
	mgr, err := mq.NewNetworkMgr(connPool, *hostUri, opts, handler)
	Expect(err).ShouldNot(HaveOccurred())
	testNetMgrs = append(testNetMgrs, mgr)
	Expect(mgr.WaitReady(context.Background(), waitTimeout)).ShouldNot(HaveOccurred())
}

// Test new managers with wrong options.
func netNewWrongOpts() {
	connPool := mq.NewConnectionPool()
	defer connPool.ForceClear()
	hostUri, err := connHostUri(testMqEngine)
	Expect(err).ShouldNot(HaveOccurred())
	handler := &netTestHandler{}

	_, err = mq.NewNetworkMgr(nil, *hostUri, netOpts(), handler)
	Expect(err).Should(HaveOccurred())

	for _, opts := range []mq.Options{
		{},
		{UnitCode: "unit_code"},
		{UnitID: "unit_id"},
		{UnitID: "unit_id", UnitCode: "unit_code"},
		{UnitID: "unit_id", UnitCode: "unit_code", ID: "id_network"},
	} {
		_, err = mq.NewNetworkMgr(connPool, *hostUri, opts, handler)
		Expect(err).Should(HaveOccurred())
	}

	wrongUri, err := url.Parse("http://localhost")
	Expect(err).ShouldNot(HaveOccurred())
	_, err = mq.NewNetworkMgr(connPool, *wrongUri, netOpts(), handler)
	Expect(err).Should(HaveOccurred())
}

// Test `Close()`.
func netClose() {
	connPool := mq.NewConnectionPool()
	hostUri, err := connHostUri(testMqEngine)
	Expect(err).ShouldNot(HaveOccurred())
	handler := &netTestHandler{}

	mgr, err := mq.NewNetworkMgr(connPool, *hostUri, netOpts(), handler)
	Expect(err).ShouldNot(HaveOccurred())

	err = mgr.Close()
	Expect(err).ShouldNot(HaveOccurred())
}

// Test `WaitReady()` and `SubscribeStatus()`.
func netWaitReady() {
	hostUri, err := connHostUri(testMqEngine)
	Expect(err).ShouldNot(HaveOccurred())
	handler := &netTestHandler{}

	mgr, err := mq.NewNetworkMgr(testMgrConns, *hostUri, netOpts(), handler)
	Expect(err).ShouldNot(HaveOccurred())
	testNetMgrs = append(testNetMgrs, mgr)
	ch, unsub := mgr.SubscribeStatus()
	defer unsub()
	Expect(mgr.WaitReady(context.Background(), waitTimeout)).ShouldNot(HaveOccurred())
	Expect(waitFor(func() bool {
		select {
		case s := <-ch:
			return s == mq.Ready
		default:
			return false
		}
	})).Should(BeTrue())

	wrongUri := *hostUri
	wrongUri.Host = "localhost:1"
	mgr, err = mq.NewNetworkMgr(testMgrConns, wrongUri, netOpts(), handler)
	Expect(err).ShouldNot(HaveOccurred())
	testNetMgrs = append(testNetMgrs, mgr)
	err = mgr.WaitReady(context.Background(), 100*time.Millisecond)
	Expect(errors.Is(err, gmq.ConnectTimeout)).Should(BeTrue())
}

// Test `OnError()` with a queue declaration error of RabbitMQ.
func netOnError() {
	if testMqEngine != EngineRabbitMQ {
		return
	}

	// Create a queue with different arguments to make the declaration of the manager fail.
	putRabbitmqQueue(netQueuePrefix+"ctrl", `{"durable":true,"arguments":{"x-max-length":10}}`)

	hostUri, err := connHostUri(testMqEngine)
	Expect(err).ShouldNot(HaveOccurred())
	handler := &netTestHandler{}
	mgr, err := mq.NewNetworkMgr(testMgrConns, *hostUri, netOpts(), handler)
	Expect(err).ShouldNot(HaveOccurred())
	testNetMgrs = append(testNetMgrs, mgr)

	Expect(waitFor(func() bool { return len(handler.getErrors()) > 0 })).Should(BeTrue())
	Expect(mgr.Status()).Should(Equal(mq.NotReady))
}

// Test generating uldata.
func netUlData(format mq.Format) func() {
	return func() {
		handler := &netTestHandler{}
		opts := netOpts()
		opts.Format = format
		mgr := newNetMgr(opts, handler)
		ulHandler := &brokerRecvHandler{}
		newBrokerQueue(netQueuePrefix+"uldata", true, ulHandler)

		now := time.Now().UTC().Truncate(time.Millisecond)
		data1 := mq.NetUlData{
			Time:        now,
			NetworkAddr: "addr1",
			Data:        []byte{1},
			Extension:   map[string]any{"key": "value"},
		}
		Expect(mgr.SendUlData(context.Background(), data1)).ShouldNot(HaveOccurred())
		data2 := mq.NetUlData{
			Time:        now.Add(time.Millisecond),
			NetworkAddr: "addr2",
			Data:        []byte{2},
		}
		Expect(mgr.SendUlData(context.Background(), data2)).ShouldNot(HaveOccurred())

		Expect(waitFor(func() bool { return len(ulHandler.received()) >= 2 })).Should(BeTrue())
		for _, m := range ulHandler.received() {
			Expect(m.contentType).Should(Equal(format.ContentType()))
			var data mq.NetUlData
			switch format {
			case mq.FormatProtobuf:
				var d msg.NetworkUlData
				Expect(proto.Unmarshal(m.payload, &d)).ShouldNot(HaveOccurred())
				data = mq.NetUlData{
					Time:        time.UnixMilli(d.Time).UTC(),
					NetworkAddr: d.NetworkAddr,
					Data:        d.Data,
				}
				if d.Extension != nil {
					Expect(json.Unmarshal(d.Extension, &data.Extension)).ShouldNot(HaveOccurred())
				}
			default:
				var d map[string]any
				Expect(json.Unmarshal(m.payload, &d)).ShouldNot(HaveOccurred())
				timeStr, _ := d["time"].(string)
				t, err := time.Parse(timeFormat, timeStr)
				Expect(err).ShouldNot(HaveOccurred())
				data.Time = t
				data.NetworkAddr, _ = d["networkAddr"].(string)
				hexData, _ := d["data"].(string)
				b, err := hex.DecodeString(hexData)
				Expect(err).ShouldNot(HaveOccurred())
				data.Data = b
				data.Extension, _ = d["extension"].(map[string]any)
				if data.NetworkAddr == "addr2" {
					Expect(d).ShouldNot(HaveKey("extension"))
				}
			}
			switch data.NetworkAddr {
			case "addr1":
				Expect(data).Should(Equal(data1))
			case "addr2":
				Expect(data).Should(Equal(data2))
			default:
				panic("receive wrong data " + data.NetworkAddr)
			}
		}
	}
}

// Test sending uldata with wrong content.
func netUlDataWrong() {
	handler := &netTestHandler{}
	mgr := newNetMgr(netOpts(), handler)

	data := mq.NetUlData{
		Time: time.Now(),
		Data: []byte{0},
	}
	Expect(mgr.SendUlData(context.Background(), data)).Should(HaveOccurred())
	data.NetworkAddr = "addr"
	data.Extension = map[string]any{"key": func() {}}
	Expect(mgr.SendUlData(context.Background(), data)).Should(HaveOccurred())

	// MQTT checks the packet size before sending.
	if testMqEngine == EngineEMQX {
		data.Extension = nil
		data.Data = make([]byte, 1024*1024)
		err := mgr.SendUlData(context.Background(), data)
		Expect(errors.Is(err, gmq.PacketTooLarge)).Should(BeTrue())
	}
}

// Test receiving dldata.
func netDlData(format mq.Format) func() {
	return func() {
		handler := &netTestHandler{}
		newNetMgr(netOpts(), handler)
		queue := newBrokerQueue(netQueuePrefix+"dldata", false, nil)

		now := time.Now().UTC().Truncate(time.Millisecond)
		datas := []mq.NetDlData{
			{DataID: "1", Pub: now, ExpiresIn: 1000, NetworkAddr: "addr1", Data: []byte{1}},
			{DataID: "2", Pub: now.Add(time.Millisecond), ExpiresIn: 2000, NetworkAddr: "addr2",
				Data: []byte{2}, Extension: map[string]any{"key": "value"}},
			{DataID: "3", Pub: now.Add(2 * time.Millisecond), ExpiresIn: 3000,
				NetworkAddr: "addr3", Data: []byte{}},
		}
		for _, d := range datas {
			var payload []byte
			switch format {
			case mq.FormatProtobuf:
				var ext []byte
				if d.Extension != nil {
					ext = toJSON(d.Extension)
				}
				var err error
				payload, err = proto.Marshal(&msg.NetworkDlData{
					DataId:      d.DataID,
					Pub:         d.Pub.UnixMilli(),
					ExpiresIn:   d.ExpiresIn,
					NetworkAddr: d.NetworkAddr,
					Data:        d.Data,
					Extension:   ext,
				})
				Expect(err).ShouldNot(HaveOccurred())
			default:
				data := map[string]any{
					"dataId":      d.DataID,
					"pub":         d.Pub.Format(timeFormat),
					"expiresIn":   d.ExpiresIn,
					"networkAddr": d.NetworkAddr,
					"data":        hex.EncodeToString(d.Data),
				}
				if d.Extension != nil {
					data["extension"] = d.Extension
				}
				payload = toJSON(data)
			}
			brokerSend(queue, payload, format.ContentType())
		}

		expectCount := expectCountAfterNack(len(datas))
		Expect(waitFor(func() bool { return len(handler.getDlData()) >= expectCount })).
			Should(BeTrue())
		for _, data := range handler.getDlData() {
			idx := slices.IndexFunc(datas, func(d mq.NetDlData) bool { return d.DataID == data.DataID })
			Expect(idx).ShouldNot(Equal(-1), "receive wrong data "+data.DataID)
			d := datas[idx]
			Expect(data.Pub.Equal(d.Pub)).Should(BeTrue())
			Expect(data.ExpiresIn).Should(Equal(d.ExpiresIn))
			Expect(data.NetworkAddr).Should(Equal(d.NetworkAddr))
			Expect(hex.EncodeToString(data.Data)).Should(Equal(hex.EncodeToString(d.Data)))
			Expect(data.Extension).Should(Equal(d.Extension))
		}
	}
}

// Test receiving dldata with wrong content.
func netDlDataWrong() {
	handler := &netTestHandler{}
	newNetMgr(netOpts(), handler)
	queue := newBrokerQueue(netQueuePrefix+"dldata", false, nil)

	brokerSend(queue, []byte("{"), "")
	now := time.Now().UTC()
	data := map[string]any{
		"dataId":      "1",
		"pub":         "2022-20-29T11:45:00.000Z",
		"expiresIn":   1000,
		"networkAddr": "addr1",
		"data":        "01",
	}
	brokerSend(queue, toJSON(data), "")
	data["pub"] = now.Format(timeFormat)
	data["data"] = "gg"
	brokerSend(queue, toJSON(data), "")
	data["data"] = "01"
	brokerSend(queue, toJSON(data), "text/plain")
	brokerSend(queue, []byte{0xff, 0xff}, mq.ContentTypeProtobuf)
	payload, err := proto.Marshal(&msg.NetworkDlData{DataId: "1", Extension: []byte("1")})
	Expect(err).ShouldNot(HaveOccurred())
	brokerSend(queue, payload, mq.ContentTypeProtobuf)

	time.Sleep(1 * time.Second)
	Expect(handler.getDlData()).Should(BeEmpty())
}

// Test generating dldata-result.
func netDlDataResult(format mq.Format) func() {
	return func() {
		handler := &netTestHandler{}
		opts := netOpts()
		opts.Format = format
		mgr := newNetMgr(opts, handler)
		resultHandler := &brokerRecvHandler{}
		newBrokerQueue(netQueuePrefix+"dldata-result", true, resultHandler)

		datas := []mq.NetDlDataResult{
			{DataID: "1", Status: -1},
			{DataID: "2", Status: 1, Message: "error"},
		}
		for _, d := range datas {
			Expect(mgr.SendDlDataResult(context.Background(), d)).ShouldNot(HaveOccurred())
		}

		Expect(waitFor(func() bool { return len(resultHandler.received()) >= 2 })).Should(BeTrue())
		for _, m := range resultHandler.received() {
			Expect(m.contentType).Should(Equal(format.ContentType()))
			var data mq.NetDlDataResult
			switch format {
			case mq.FormatProtobuf:
				var d msg.DlDataResult
				Expect(proto.Unmarshal(m.payload, &d)).ShouldNot(HaveOccurred())
				data = mq.NetDlDataResult{
					DataID:  d.DataId,
					Status:  int(d.Status),
					Message: d.GetMessage(),
				}
				if data.DataID == "1" {
					Expect(d.Message).Should(BeNil())
				}
			default:
				Expect(json.Unmarshal(m.payload, &data)).ShouldNot(HaveOccurred())
				if data.DataID == "1" {
					Expect(string(m.payload)).ShouldNot(ContainSubstring("message"))
				}
			}
			idx := slices.IndexFunc(datas, func(d mq.NetDlDataResult) bool {
				return d.DataID == data.DataID
			})
			Expect(idx).ShouldNot(Equal(-1), "receive wrong data "+data.DataID)
			Expect(data).Should(Equal(datas[idx]))
		}
	}
}

// Test sending dldata-result with wrong content.
func netDlDataResultWrong() {
	handler := &netTestHandler{}
	mgr := newNetMgr(netOpts(), handler)

	data := mq.NetDlDataResult{Status: 0}
	Expect(mgr.SendDlDataResult(context.Background(), data)).Should(HaveOccurred())
}

// Test receiving ctrl.
func netCtrl(format mq.Format) func() {
	return func() {
		handler := &netTestHandler{}
		newNetMgr(netOpts(), handler)
		queue := newBrokerQueue(netQueuePrefix+"ctrl", false, nil)

		now := time.Now().UTC().Truncate(time.Millisecond)
		ctrls := []netTestCtrl{
			{"add-device", now, mq.NetCtrlAddDevice{NetworkAddr: "addr1"}},
			{"add-device-bulk", now, mq.NetCtrlAddDeviceBulk{NetworkAddrs: []string{"addr2"}}},
			{"add-device-range", now, mq.NetCtrlAddDeviceRange{StartAddr: "0001", EndAddr: "0002"}},
			{"del-device", now, mq.NetCtrlDelDevice{NetworkAddr: "addr4"}},
			{"del-device-bulk", now, mq.NetCtrlDelDeviceBulk{NetworkAddrs: []string{"addr5"}}},
			{"del-device-range", now, mq.NetCtrlDelDeviceRange{StartAddr: "0003", EndAddr: "0004"}},
		}
		for _, c := range ctrls {
			var payload []byte
			switch format {
			case mq.FormatProtobuf:
				data := &msg.NetworkCtrl{Time: c.time.UnixMilli()}
				switch new := c.new.(type) {
				case mq.NetCtrlAddDevice:
					data.Operation = &msg.NetworkCtrl_AddDevice{
						AddDevice: &msg.NetworkCtrlAddr{NetworkAddr: new.NetworkAddr},
					}
				case mq.NetCtrlAddDeviceBulk:
					data.Operation = &msg.NetworkCtrl_AddDeviceBulk{
						AddDeviceBulk: &msg.NetworkCtrlAddrs{NetworkAddrs: new.NetworkAddrs},
					}
				case mq.NetCtrlAddDeviceRange:
					data.Operation = &msg.NetworkCtrl_AddDeviceRange{
						AddDeviceRange: &msg.NetworkCtrlAddrRange{
							StartAddr: new.StartAddr,
							EndAddr:   new.EndAddr,
						},
					}
				case mq.NetCtrlDelDevice:
					data.Operation = &msg.NetworkCtrl_DelDevice{
						DelDevice: &msg.NetworkCtrlAddr{NetworkAddr: new.NetworkAddr},
					}
				case mq.NetCtrlDelDeviceBulk:
					data.Operation = &msg.NetworkCtrl_DelDeviceBulk{
						DelDeviceBulk: &msg.NetworkCtrlAddrs{NetworkAddrs: new.NetworkAddrs},
					}
				case mq.NetCtrlDelDeviceRange:
					data.Operation = &msg.NetworkCtrl_DelDeviceRange{
						DelDeviceRange: &msg.NetworkCtrlAddrRange{
							StartAddr: new.StartAddr,
							EndAddr:   new.EndAddr,
						},
					}
				}
				var err error
				payload, err = proto.Marshal(data)
				Expect(err).ShouldNot(HaveOccurred())
			default:
				payload = toJSON(map[string]any{
					"time":      c.time.Format(timeFormat),
					"operation": c.operation,
					"new":       c.new,
				})
			}
			// Send twice because the first one of each operation is NACK.
			brokerSend(queue, payload, format.ContentType())
			brokerSend(queue, payload, format.ContentType())
		}

		expectCount := len(ctrls)
		if testMqEngine == EngineRabbitMQ {
			expectCount *= 2
		}
		Expect(waitFor(func() bool { return len(handler.getCtrl()) >= expectCount })).
			Should(BeTrue())
		for _, recv := range handler.getCtrl() {
			idx := slices.IndexFunc(ctrls, func(c netTestCtrl) bool {
				return c.operation == recv.operation
			})
			Expect(idx).ShouldNot(Equal(-1), "receive wrong operation "+recv.operation)
			Expect(recv.time.Equal(ctrls[idx].time)).Should(BeTrue())
			Expect(recv.new).Should(Equal(ctrls[idx].new))
		}
	}
}

// Test receiving ctrl with wrong content.
func netCtrlWrong() {
	handler := &netTestHandler{}
	newNetMgr(netOpts(), handler)
	queue := newBrokerQueue(netQueuePrefix+"ctrl", false, nil)

	for _, data := range []string{
		`{`,
		`{"time":"2022-20-29T11:45:00.000Z"}`,
		`{"time":"2022-10-29T11:45:00.000Z","operation":"unknown","new":{}}`,
		`{"time":"2022-10-29T11:45:00.000Z","operation":"add-device","new":1}`,
		`{"time":"2022-10-29T11:45:00.000Z","operation":"add-device-bulk","new":1}`,
		`{"time":"2022-10-29T11:45:00.000Z","operation":"add-device-range","new":1}`,
		`{"time":"2022-10-29T11:45:00.000Z","operation":"del-device","new":1}`,
		`{"time":"2022-10-29T11:45:00.000Z","operation":"del-device-bulk","new":1}`,
		`{"time":"2022-10-29T11:45:00.000Z","operation":"del-device-range","new":1}`,
	} {
		brokerSend(queue, []byte(data), "")
	}
	brokerSend(queue, []byte(`{"time":"2022-10-29T11:45:00.000Z","operation":"add-device",`+
		`"new":{"networkAddr":"addr"}}`), "text/plain")
	brokerSend(queue, []byte{0xff, 0xff}, mq.ContentTypeProtobuf)
	payload, err := proto.Marshal(&msg.NetworkCtrl{Time: 1})
	Expect(err).ShouldNot(HaveOccurred())
	brokerSend(queue, payload, mq.ContentTypeProtobuf)

	time.Sleep(1 * time.Second)
	Expect(handler.getCtrl()).Should(BeEmpty())
}
