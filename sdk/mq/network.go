package mq

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/url"
	"time"

	"google.golang.org/protobuf/proto"

	gmq "github.com/woofdogtw/sylvia-iot-go/general-mq"

	"github.com/woofdogtw/sylvia-iot-go/sdk/constants"
	"github.com/woofdogtw/sylvia-iot-go/sdk/internal/otelutil"
	"github.com/woofdogtw/sylvia-iot-go/sdk/mq/msg"
)

// Uplink data from network to broker.
type NetUlData struct {
	Time        time.Time
	NetworkAddr string
	Data        []byte
	Extension   map[string]any
}

// Downlink data from broker to network.
type NetDlData struct {
	DataID      string
	Pub         time.Time
	ExpiresIn   int64
	NetworkAddr string
	Data        []byte
	Extension   map[string]any
}

// Downlink data result when processing or completing data transfer to the device.
type NetDlDataResult struct {
	DataID  string `json:"dataId"`
	Status  int    `json:"status"`
	Message string `json:"message,omitempty"`
}

// `add-device` control data.
type NetCtrlAddDevice struct {
	NetworkAddr string `json:"networkAddr"`
}

// `add-device-bulk` control data.
type NetCtrlAddDeviceBulk struct {
	NetworkAddrs []string `json:"networkAddrs"`
}

// `add-device-range` control data.
type NetCtrlAddDeviceRange struct {
	StartAddr string `json:"startAddr"`
	EndAddr   string `json:"endAddr"`
}

// `del-device` control data.
type NetCtrlDelDevice struct {
	NetworkAddr string `json:"networkAddr"`
}

// `del-device-bulk` control data.
type NetCtrlDelDeviceBulk struct {
	NetworkAddrs []string `json:"networkAddrs"`
}

// `del-device-range` control data.
type NetCtrlDelDeviceRange struct {
	StartAddr string `json:"startAddr"`
	EndAddr   string `json:"endAddr"`
}

// The manager for network queues.
type NetworkMgr struct {
	opts Options

	// Information for delete connection automatically.
	connPool *ConnectionPool
	connKey  string

	uldata       gmq.GmqQueue
	dldata       gmq.GmqQueue
	dldataResult gmq.GmqQueue
	ctrl         gmq.GmqQueue

	status  *mgrStatusCell
	handler NetMgrEventHandler
}

// Event handler interface for the `NetworkMgr`.
//
// The context of data handlers contains the consumer span of the message. Use it to send data to
// continue the trace.
type NetMgrEventHandler interface {
	// Fired when a queue error occurs.
	OnError(mgr *NetworkMgr, err error)

	// Fired when one of the manager's queues encounters a state change.
	OnStatusChange(mgr *NetworkMgr, status MgrStatus)

	// Fired when a `DlData` data is received.
	//
	// Return error will NACK the data.
	// The data may will be received again depending on the protocol (such as AMQP).
	OnDlData(ctx context.Context, mgr *NetworkMgr, data *NetDlData) error

	// Fired when a `add-device` control data is received.
	//
	// Return error will NACK the data.
	// The data may will be received again depending on the protocol (such as AMQP).
	OnCtrlAddDevice(ctx context.Context, mgr *NetworkMgr, time time.Time, new *NetCtrlAddDevice) error

	// Fired when a `add-device-bulk` control data is received.
	//
	// Return error will NACK the data.
	// The data may will be received again depending on the protocol (such as AMQP).
	OnCtrlAddDeviceBulk(ctx context.Context, mgr *NetworkMgr, time time.Time,
		new *NetCtrlAddDeviceBulk) error

	// Fired when a `add-device-range` control data is received.
	//
	// Return error will NACK the data.
	// The data may will be received again depending on the protocol (such as AMQP).
	OnCtrlAddDeviceRange(ctx context.Context, mgr *NetworkMgr, time time.Time,
		new *NetCtrlAddDeviceRange) error

	// Fired when a `del-device` control data is received.
	//
	// Return error will NACK the data.
	// The data may will be received again depending on the protocol (such as AMQP).
	OnCtrlDelDevice(ctx context.Context, mgr *NetworkMgr, time time.Time, new *NetCtrlDelDevice) error

	// Fired when a `del-device-bulk` control data is received.
	//
	// Return error will NACK the data.
	// The data may will be received again depending on the protocol (such as AMQP).
	OnCtrlDelDeviceBulk(ctx context.Context, mgr *NetworkMgr, time time.Time,
		new *NetCtrlDelDeviceBulk) error

	// Fired when a `del-device-range` control data is received.
	//
	// Return error will NACK the data.
	// The data may will be received again depending on the protocol (such as AMQP).
	OnCtrlDelDeviceRange(ctx context.Context, mgr *NetworkMgr, time time.Time,
		new *NetCtrlDelDeviceRange) error
}

// The event handler for `gmq.GmqQueue`.
type netMgrMqEventHandler struct {
	mgr *NetworkMgr
}

type netUlDataInner struct {
	Time        string         `json:"time"`
	NetworkAddr string         `json:"networkAddr"`
	Data        string         `json:"data"`
	Extension   map[string]any `json:"extension,omitempty"`
}

type netDlDataInner struct {
	DataID      string         `json:"dataId"`
	Pub         string         `json:"pub"`
	ExpiresIn   int64          `json:"expiresIn"`
	NetworkAddr string         `json:"networkAddr"`
	Data        string         `json:"data"`
	Extension   map[string]any `json:"extension,omitempty"`
}

// The decoded control message.
type netCtrlMsg struct {
	time time.Time
	// One of `*NetCtrl*` types.
	new any
}

// The JSON control message.
type netCtrlInner struct {
	Operation string          `json:"operation"`
	Time      string          `json:"time"`
	New       json.RawMessage `json:"new"`
}

// Constants.
const (
	netQueuePrefix = "broker.network"
)

// Control operations.
const (
	ctrlAddDevice      = "add-device"
	ctrlAddDeviceBulk  = "add-device-bulk"
	ctrlAddDeviceRange = "add-device-range"
	ctrlDelDevice      = "del-device"
	ctrlDelDeviceBulk  = "del-device-bulk"
	ctrlDelDeviceRange = "del-device-range"
)

var _ gmq.QueueEventHandler = (*netMgrMqEventHandler)(nil)
var _ gmq.QueueMessageHandler = (*netMgrMqEventHandler)(nil)

// To create a manager instance.
func NewNetworkMgr(
	connPool *ConnectionPool,
	hostUri url.URL,
	opts Options,
	handler NetMgrEventHandler,
) (*NetworkMgr, error) {
	conn, key, err := getConnection(connPool, hostUri, opts.TLSConfig, opts.Prefetch)
	if err != nil {
		return nil, err
	}

	queues, err := newDataQueues(conn, opts, netQueuePrefix, true)
	if err != nil {
		return nil, err
	}

	mgr := &NetworkMgr{
		opts:         opts,
		connPool:     connPool,
		connKey:      key,
		uldata:       queues.uldata,
		dldata:       queues.dldata,
		dldataResult: queues.dldataResult,
		ctrl:         queues.ctrl,
		status:       newMgrStatusCell(),
		handler:      handler,
	}
	mqHandler := &netMgrMqEventHandler{mgr: mgr}
	mgr.uldata.SetHandler(mqHandler)
	if err := mgr.uldata.Connect(); err != nil {
		return nil, err
	}
	mgr.dldata.SetHandler(mqHandler)
	mgr.dldata.SetMsgHandler(mqHandler)
	if err := mgr.dldata.Connect(); err != nil {
		return nil, err
	}
	mgr.dldataResult.SetHandler(mqHandler)
	if err := mgr.dldataResult.Connect(); err != nil {
		return nil, err
	}
	mgr.ctrl.SetHandler(mqHandler)
	mgr.ctrl.SetMsgHandler(mqHandler)
	if err := mgr.ctrl.Connect(); err != nil {
		return nil, err
	}
	conn.add(4)
	return mgr, nil
}

// The associated unit ID of the network.
func (mgr *NetworkMgr) UnitID() string {
	return mgr.opts.UnitID
}

// The associated unit code of the network.
func (mgr *NetworkMgr) UnitCode() string {
	return mgr.opts.UnitCode
}

// The network ID.
func (mgr *NetworkMgr) ID() string {
	return mgr.opts.ID
}

// The network code.
func (mgr *NetworkMgr) Name() string {
	return mgr.opts.Name
}

// Manager status.
func (mgr *NetworkMgr) Status() MgrStatus {
	return mgr.status.get()
}

// To subscribe the manager status. The channel receives the current status first and then keeps
// the latest status only. Call the returned function to unsubscribe.
func (mgr *NetworkMgr) SubscribeStatus() (<-chan MgrStatus, func()) {
	return mgr.status.subscribe()
}

// To wait for `Ready`. Returns `gmq.ConnectTimeout` for the timeout and the context error when
// `ctx` is done. `timeout` less than or equal to zero means no timeout except `ctx`.
func (mgr *NetworkMgr) WaitReady(ctx context.Context, timeout time.Duration) error {
	return mgr.status.waitReady(ctx, timeout)
}

// Detail status of each message queue. Please ignore `DlDataResp`.
func (mgr *NetworkMgr) MqStatus() DataMqStatus {
	return DataMqStatus{
		UlData:       mgr.uldata.Status(),
		DlData:       mgr.dldata.Status(),
		DlDataResp:   gmq.Closed,
		DlDataResult: mgr.dldataResult.Status(),
		Ctrl:         mgr.ctrl.Status(),
	}
}

// To close the manager queues.
// The underlying connection will be closed when there are no queues use it.
func (mgr *NetworkMgr) Close() error {
	if err := mgr.uldata.Close(); err != nil {
		return err
	} else if err = mgr.dldata.Close(); err != nil {
		return err
	} else if err = mgr.dldataResult.Close(); err != nil {
		return err
	} else if err = mgr.ctrl.Close(); err != nil {
		return err
	}

	return removeConnection(mgr.connPool, mgr.connKey, 4)
}

// Send uplink data `UlData` to the broker. The data is sent in the background after checking the
// message size, and the error such as `gmq.PacketTooLarge` is returned immediately.
//
// The trace context of `ctx` is propagated with message headers. The background sending is not
// canceled with `ctx`.
func (mgr *NetworkMgr) SendUlData(ctx context.Context, data NetUlData) error {
	if data.NetworkAddr == "" {
		return errors.New(errParamNetDev)
	}

	var payload []byte
	var err error
	switch mgr.opts.Format {
	case FormatProtobuf:
		payload, err = proto.Marshal(&msg.NetworkUlData{
			Time:        data.Time.UnixMilli(),
			NetworkAddr: data.NetworkAddr,
			Data:        data.Data,
			Extension:   jsonToBytes(data.Extension),
		})
	default:
		payload, err = json.Marshal(netUlDataInner{
			Time:        data.Time.UTC().Format(constants.TimeFormat),
			NetworkAddr: data.NetworkAddr,
			Data:        hex.EncodeToString(data.Data),
			Extension:   data.Extension,
		})
	}
	if err != nil {
		return err
	}
	return sendMsg(ctx, mgr.uldata, mgr.opts.Format, payload)
}

// Send downlink result data `DlDataResult` to the broker. The data is sent in the background after
// checking the message size, and the error such as `gmq.PacketTooLarge` is returned immediately.
//
// The trace context of `ctx` is propagated with message headers. The background sending is not
// canceled with `ctx`.
func (mgr *NetworkMgr) SendDlDataResult(ctx context.Context, data NetDlDataResult) error {
	if data.DataID == "" {
		return errors.New(errParamDataID)
	}

	var payload []byte
	var err error
	switch mgr.opts.Format {
	case FormatProtobuf:
		payload, err = proto.Marshal(&msg.DlDataResult{
			DataId:  data.DataID,
			Status:  int32(data.Status),
			Message: optString(data.Message),
		})
	default:
		payload, err = json.Marshal(data)
	}
	if err != nil {
		return err
	}
	return sendMsg(ctx, mgr.dldataResult, mgr.opts.Format, payload)
}

func (h *netMgrMqEventHandler) OnStatus(queue gmq.GmqQueue, status gmq.Status) {
	mgr := h.mgr
	queues := []gmq.GmqQueue{mgr.uldata, mgr.dldata, mgr.dldataResult, mgr.ctrl}
	mgr.status.update(queues, func(status MgrStatus) {
		if handler := mgr.handler; handler != nil {
			handler.OnStatusChange(mgr, status)
		}
	})
}

func (h *netMgrMqEventHandler) OnError(queue gmq.GmqQueue, err error) {
	if handler := h.mgr.handler; handler != nil {
		handler.OnError(h.mgr, err)
	}
}

func (h *netMgrMqEventHandler) OnMessage(queue gmq.GmqQueue, message gmq.Message) {
	ctx, span := otelutil.MqSpan(queue.Name(), message.Headers())
	defer span.End()

	format, ok := FormatFromContentType(message.ContentType())
	handler := h.mgr.handler
	if !ok || handler == nil {
		_ = message.Ack()
		return
	}

	var err error
	switch queue.Name() {
	case h.mgr.dldata.Name():
		var data *NetDlData
		if data, err = decodeNetDlData(message.Payload(), format); err != nil {
			_ = message.Ack()
			return
		}
		err = handler.OnDlData(ctx, h.mgr, data)
	case h.mgr.ctrl.Name():
		var ctrl *netCtrlMsg
		if ctrl, err = decodeNetCtrl(message.Payload(), format); err != nil {
			_ = message.Ack()
			return
		}
		switch new := ctrl.new.(type) {
		case *NetCtrlAddDevice:
			err = handler.OnCtrlAddDevice(ctx, h.mgr, ctrl.time, new)
		case *NetCtrlAddDeviceBulk:
			err = handler.OnCtrlAddDeviceBulk(ctx, h.mgr, ctrl.time, new)
		case *NetCtrlAddDeviceRange:
			err = handler.OnCtrlAddDeviceRange(ctx, h.mgr, ctrl.time, new)
		case *NetCtrlDelDevice:
			err = handler.OnCtrlDelDevice(ctx, h.mgr, ctrl.time, new)
		case *NetCtrlDelDeviceBulk:
			err = handler.OnCtrlDelDeviceBulk(ctx, h.mgr, ctrl.time, new)
		case *NetCtrlDelDeviceRange:
			err = handler.OnCtrlDelDeviceRange(ctx, h.mgr, ctrl.time, new)
		}
	}
	if err != nil {
		_ = message.Nack()
	} else {
		_ = message.Ack()
	}
}

func decodeNetDlData(payload []byte, format Format) (*NetDlData, error) {
	if format == FormatProtobuf {
		var data msg.NetworkDlData
		if err := proto.Unmarshal(payload, &data); err != nil {
			return nil, err
		}
		extension, err := bytesToJSON(data.Extension)
		if err != nil {
			return nil, err
		}
		return &NetDlData{
			DataID:      data.DataId,
			Pub:         time.UnixMilli(data.Pub).UTC(),
			ExpiresIn:   data.ExpiresIn,
			NetworkAddr: data.NetworkAddr,
			Data:        data.Data,
			Extension:   extension,
		}, nil
	}

	var data netDlDataInner
	if err := json.Unmarshal(payload, &data); err != nil {
		return nil, err
	}
	dataBytes, err := hex.DecodeString(data.Data)
	if err != nil {
		return nil, err
	}
	dPub, err := parseTime(data.Pub)
	if err != nil {
		return nil, err
	}
	return &NetDlData{
		DataID:      data.DataID,
		Pub:         dPub,
		ExpiresIn:   data.ExpiresIn,
		NetworkAddr: data.NetworkAddr,
		Data:        dataBytes,
		Extension:   data.Extension,
	}, nil
}

func decodeNetCtrl(payload []byte, format Format) (*netCtrlMsg, error) {
	if format == FormatProtobuf {
		var data msg.NetworkCtrl
		if err := proto.Unmarshal(payload, &data); err != nil {
			return nil, err
		}
		ctrl := &netCtrlMsg{time: time.UnixMilli(data.Time).UTC()}
		switch op := data.Operation.(type) {
		case *msg.NetworkCtrl_AddDevice:
			ctrl.new = &NetCtrlAddDevice{NetworkAddr: op.AddDevice.GetNetworkAddr()}
		case *msg.NetworkCtrl_AddDeviceBulk:
			ctrl.new = &NetCtrlAddDeviceBulk{NetworkAddrs: op.AddDeviceBulk.GetNetworkAddrs()}
		case *msg.NetworkCtrl_AddDeviceRange:
			ctrl.new = &NetCtrlAddDeviceRange{
				StartAddr: op.AddDeviceRange.GetStartAddr(),
				EndAddr:   op.AddDeviceRange.GetEndAddr(),
			}
		case *msg.NetworkCtrl_DelDevice:
			ctrl.new = &NetCtrlDelDevice{NetworkAddr: op.DelDevice.GetNetworkAddr()}
		case *msg.NetworkCtrl_DelDeviceBulk:
			ctrl.new = &NetCtrlDelDeviceBulk{NetworkAddrs: op.DelDeviceBulk.GetNetworkAddrs()}
		case *msg.NetworkCtrl_DelDeviceRange:
			ctrl.new = &NetCtrlDelDeviceRange{
				StartAddr: op.DelDeviceRange.GetStartAddr(),
				EndAddr:   op.DelDeviceRange.GetEndAddr(),
			}
		default:
			return nil, errors.New("no operation")
		}
		return ctrl, nil
	}

	var data netCtrlInner
	if err := json.Unmarshal(payload, &data); err != nil {
		return nil, err
	}
	dTime, err := parseTime(data.Time)
	if err != nil {
		return nil, err
	}
	ctrl := &netCtrlMsg{time: dTime}
	switch data.Operation {
	case ctrlAddDevice:
		ctrl.new = &NetCtrlAddDevice{}
	case ctrlAddDeviceBulk:
		ctrl.new = &NetCtrlAddDeviceBulk{}
	case ctrlAddDeviceRange:
		ctrl.new = &NetCtrlAddDeviceRange{}
	case ctrlDelDevice:
		ctrl.new = &NetCtrlDelDevice{}
	case ctrlDelDeviceBulk:
		ctrl.new = &NetCtrlDelDeviceBulk{}
	case ctrlDelDeviceRange:
		ctrl.new = &NetCtrlDelDeviceRange{}
	default:
		return nil, errors.New("unknown operation " + data.Operation)
	}
	if err := json.Unmarshal(data.New, ctrl.new); err != nil {
		return nil, err
	}
	return ctrl, nil
}
