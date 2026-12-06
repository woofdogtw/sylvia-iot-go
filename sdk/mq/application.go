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

	"github.com/woofdogtw/sylvia-iot-go/sdk/internal/otelutil"
	"github.com/woofdogtw/sylvia-iot-go/sdk/mq/msg"
)

// Uplink data from broker to application.
type AppUlData struct {
	DataID      string
	Time        time.Time
	Pub         time.Time
	DeviceID    string
	NetworkID   string
	NetworkCode string
	NetworkAddr string
	IsPublic    bool
	Data        []byte
	Extension   map[string]any
}

// Downlink data from application to broker.
type AppDlData struct {
	CorrelationID string
	DeviceID      string
	NetworkCode   string
	NetworkAddr   string
	Data          []byte
	Extension     map[string]any
}

// Downlink data response for `DlData`.
type AppDlDataResp struct {
	CorrelationID string `json:"correlationId"`
	DataID        string `json:"dataId"`
	Error         string `json:"error"`
	Message       string `json:"message"`
}

// Downlink data result when processing or completing data transfer to the device.
type AppDlDataResult struct {
	DataID  string `json:"dataId"`
	Status  int    `json:"status"`
	Message string `json:"message"`
}

// The manager for application queues.
type ApplicationMgr struct {
	opts Options

	// Information for delete connection automatically.
	connPool *ConnectionPool
	connKey  string

	uldata       gmq.GmqQueue
	dldata       gmq.GmqQueue
	dldataResp   gmq.GmqQueue
	dldataResult gmq.GmqQueue

	status  *mgrStatusCell
	handler AppMgrEventHandler
}

// Event handler interface for the `ApplicationMgr`.
//
// The context of data handlers contains the consumer span of the message. Use it to send data to
// continue the trace.
type AppMgrEventHandler interface {
	// Fired when a queue error occurs.
	OnError(mgr *ApplicationMgr, err error)

	// Fired when one of the manager's queues encounters a state change.
	OnStatusChange(mgr *ApplicationMgr, status MgrStatus)

	// Fired when a `UlData` data is received.
	//
	// Return error will NACK the data.
	// The data may will be received again depending on the protocol (such as AMQP).
	OnUlData(ctx context.Context, mgr *ApplicationMgr, data *AppUlData) error

	// Fired when a `DlDataResp` data is received.
	//
	// Return error will NACK the data.
	// The data may will be received again depending on the protocol (such as AMQP).
	OnDlDataResp(ctx context.Context, mgr *ApplicationMgr, data *AppDlDataResp) error

	// Fired when a `DlDataResult` data is received.
	//
	// Return error will NACK the data.
	// The data may will be received again depending on the protocol (such as AMQP).
	OnDlDataResult(ctx context.Context, mgr *ApplicationMgr, data *AppDlDataResult) error
}

// The event handler for `gmq.GmqQueue`.
type appMgrMqEventHandler struct {
	mgr *ApplicationMgr
}

type appUlDataInner struct {
	DataID      string         `json:"dataId"`
	Time        string         `json:"time"`
	Pub         string         `json:"pub"`
	DeviceID    string         `json:"deviceId"`
	NetworkID   string         `json:"networkId"`
	NetworkCode string         `json:"networkCode"`
	NetworkAddr string         `json:"networkAddr"`
	IsPublic    bool           `json:"isPublic"`
	Data        string         `json:"data"`
	Extension   map[string]any `json:"extension"`
}

type appDlDataInner struct {
	CorrelationID string         `json:"correlationId"`
	DeviceID      string         `json:"deviceId,omitempty"`
	NetworkCode   string         `json:"networkCode,omitempty"`
	NetworkAddr   string         `json:"networkAddr,omitempty"`
	Data          string         `json:"data"`
	Extension     map[string]any `json:"extension,omitempty"`
}

// Constants.
const (
	appQueuePrefix = "broker.application"
)

var _ gmq.QueueEventHandler = (*appMgrMqEventHandler)(nil)
var _ gmq.QueueMessageHandler = (*appMgrMqEventHandler)(nil)

// To create a manager instance.
func NewApplicationMgr(
	connPool *ConnectionPool,
	hostUri url.URL,
	opts Options,
	handler AppMgrEventHandler,
) (*ApplicationMgr, error) {
	if opts.UnitID == "" {
		return nil, errors.New("`UnitID` cannot be empty for application")
	}

	conn, key, err := getConnection(connPool, hostUri, opts.TLSConfig, opts.Prefetch)
	if err != nil {
		return nil, err
	}

	queues, err := newDataQueues(conn, opts, appQueuePrefix, false)
	if err != nil {
		return nil, err
	}

	mgr := &ApplicationMgr{
		opts:         opts,
		connPool:     connPool,
		connKey:      key,
		uldata:       queues.uldata,
		dldata:       queues.dldata,
		dldataResp:   queues.dldataResp,
		dldataResult: queues.dldataResult,
		status:       newMgrStatusCell(),
		handler:      handler,
	}
	mqHandler := &appMgrMqEventHandler{mgr: mgr}
	mgr.uldata.SetHandler(mqHandler)
	mgr.uldata.SetMsgHandler(mqHandler)
	if err := mgr.uldata.Connect(); err != nil {
		return nil, err
	}
	mgr.dldata.SetHandler(mqHandler)
	if err := mgr.dldata.Connect(); err != nil {
		return nil, err
	}
	mgr.dldataResp.SetHandler(mqHandler)
	mgr.dldataResp.SetMsgHandler(mqHandler)
	if err := mgr.dldataResp.Connect(); err != nil {
		return nil, err
	}
	mgr.dldataResult.SetHandler(mqHandler)
	mgr.dldataResult.SetMsgHandler(mqHandler)
	if err := mgr.dldataResult.Connect(); err != nil {
		return nil, err
	}
	conn.add(4)
	return mgr, nil
}

// The associated unit ID of the application.
func (mgr *ApplicationMgr) UnitID() string {
	return mgr.opts.UnitID
}

// The associated unit code of the application.
func (mgr *ApplicationMgr) UnitCode() string {
	return mgr.opts.UnitCode
}

// The application ID.
func (mgr *ApplicationMgr) ID() string {
	return mgr.opts.ID
}

// The application code.
func (mgr *ApplicationMgr) Name() string {
	return mgr.opts.Name
}

// Manager status.
func (mgr *ApplicationMgr) Status() MgrStatus {
	return mgr.status.get()
}

// To subscribe the manager status. The channel receives the current status first and then keeps
// the latest status only. Call the returned function to unsubscribe.
func (mgr *ApplicationMgr) SubscribeStatus() (<-chan MgrStatus, func()) {
	return mgr.status.subscribe()
}

// To wait for `Ready`. Returns `gmq.ConnectTimeout` for the timeout and the context error when
// `ctx` is done. `timeout` less than or equal to zero means no timeout except `ctx`.
func (mgr *ApplicationMgr) WaitReady(ctx context.Context, timeout time.Duration) error {
	return mgr.status.waitReady(ctx, timeout)
}

// Detail status of each message queue. Please ignore `Ctrl`.
func (mgr *ApplicationMgr) MqStatus() DataMqStatus {
	return DataMqStatus{
		UlData:       mgr.uldata.Status(),
		DlData:       mgr.dldata.Status(),
		DlDataResp:   mgr.dldataResp.Status(),
		DlDataResult: mgr.dldataResult.Status(),
		Ctrl:         gmq.Closed,
	}
}

// To close the manager queues.
// The underlying connection will be closed when there are no queues use it.
func (mgr *ApplicationMgr) Close() error {
	if err := mgr.uldata.Close(); err != nil {
		return err
	} else if err = mgr.dldata.Close(); err != nil {
		return err
	} else if err = mgr.dldataResp.Close(); err != nil {
		return err
	} else if err = mgr.dldataResult.Close(); err != nil {
		return err
	}

	return removeConnection(mgr.connPool, mgr.connKey, 4)
}

// Send downlink data `DlData` to the broker. The data is sent in the background after checking the
// message size, and the error such as `gmq.PacketTooLarge` is returned immediately.
//
// The trace context of `ctx` is propagated with message headers. The background sending is not
// canceled with `ctx`.
func (mgr *ApplicationMgr) SendDlData(ctx context.Context, data AppDlData) error {
	if data.CorrelationID == "" {
		return errors.New(errParamCorrID)
	}
	if data.DeviceID == "" && (data.NetworkCode == "" || data.NetworkAddr == "") {
		return errors.New(errParamAppDev)
	}

	var payload []byte
	var err error
	switch mgr.opts.Format {
	case FormatProtobuf:
		payload, err = proto.Marshal(&msg.ApplicationDlData{
			CorrelationId: data.CorrelationID,
			DeviceId:      optString(data.DeviceID),
			NetworkCode:   optString(data.NetworkCode),
			NetworkAddr:   optString(data.NetworkAddr),
			Data:          data.Data,
			Extension:     jsonToBytes(data.Extension),
		})
	default:
		payload, err = json.Marshal(appDlDataInner{
			CorrelationID: data.CorrelationID,
			DeviceID:      data.DeviceID,
			NetworkCode:   data.NetworkCode,
			NetworkAddr:   data.NetworkAddr,
			Data:          hex.EncodeToString(data.Data),
			Extension:     data.Extension,
		})
	}
	if err != nil {
		return err
	}
	return sendMsg(ctx, mgr.dldata, mgr.opts.Format, payload)
}

func (h *appMgrMqEventHandler) OnStatus(queue gmq.GmqQueue, status gmq.Status) {
	mgr := h.mgr
	queues := []gmq.GmqQueue{mgr.uldata, mgr.dldata, mgr.dldataResp, mgr.dldataResult}
	mgr.status.update(queues, func(status MgrStatus) {
		if handler := mgr.handler; handler != nil {
			handler.OnStatusChange(mgr, status)
		}
	})
}

func (h *appMgrMqEventHandler) OnError(queue gmq.GmqQueue, err error) {
	if handler := h.mgr.handler; handler != nil {
		handler.OnError(h.mgr, err)
	}
}

func (h *appMgrMqEventHandler) OnMessage(queue gmq.GmqQueue, message gmq.Message) {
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
	case h.mgr.uldata.Name():
		var data *AppUlData
		if data, err = decodeAppUlData(message.Payload(), format); err != nil {
			_ = message.Ack()
			return
		}
		err = handler.OnUlData(ctx, h.mgr, data)
	case h.mgr.dldataResp.Name():
		var data *AppDlDataResp
		if data, err = decodeAppDlDataResp(message.Payload(), format); err != nil {
			_ = message.Ack()
			return
		}
		err = handler.OnDlDataResp(ctx, h.mgr, data)
	case h.mgr.dldataResult.Name():
		var data *AppDlDataResult
		if data, err = decodeAppDlDataResult(message.Payload(), format); err != nil {
			_ = message.Ack()
			return
		}
		err = handler.OnDlDataResult(ctx, h.mgr, data)
	}
	if err != nil {
		_ = message.Nack()
	} else {
		_ = message.Ack()
	}
}

func decodeAppUlData(payload []byte, format Format) (*AppUlData, error) {
	if format == FormatProtobuf {
		var data msg.ApplicationUlData
		if err := proto.Unmarshal(payload, &data); err != nil {
			return nil, err
		}
		extension, err := bytesToJSON(data.Extension)
		if err != nil {
			return nil, err
		}
		return &AppUlData{
			DataID:      data.DataId,
			Time:        time.UnixMilli(data.Time).UTC(),
			Pub:         time.UnixMilli(data.Pub).UTC(),
			DeviceID:    data.DeviceId,
			NetworkID:   data.NetworkId,
			NetworkCode: data.NetworkCode,
			NetworkAddr: data.NetworkAddr,
			IsPublic:    data.IsPublic,
			Data:        data.Data,
			Extension:   extension,
		}, nil
	}

	var data appUlDataInner
	if err := json.Unmarshal(payload, &data); err != nil {
		return nil, err
	}
	dataBytes, err := hex.DecodeString(data.Data)
	if err != nil {
		return nil, err
	}
	dTime, err := parseTime(data.Time)
	if err != nil {
		return nil, err
	}
	dPub, err := parseTime(data.Pub)
	if err != nil {
		return nil, err
	}
	return &AppUlData{
		DataID:      data.DataID,
		Time:        dTime,
		Pub:         dPub,
		DeviceID:    data.DeviceID,
		NetworkID:   data.NetworkID,
		NetworkCode: data.NetworkCode,
		NetworkAddr: data.NetworkAddr,
		IsPublic:    data.IsPublic,
		Data:        dataBytes,
		Extension:   data.Extension,
	}, nil
}

func decodeAppDlDataResp(payload []byte, format Format) (*AppDlDataResp, error) {
	if format == FormatProtobuf {
		var data msg.ApplicationDlDataResp
		if err := proto.Unmarshal(payload, &data); err != nil {
			return nil, err
		}
		return &AppDlDataResp{
			CorrelationID: data.CorrelationId,
			DataID:        data.GetDataId(),
			Error:         data.GetError(),
			Message:       data.GetMessage(),
		}, nil
	}

	var data AppDlDataResp
	if err := json.Unmarshal(payload, &data); err != nil {
		return nil, err
	}
	return &data, nil
}

func decodeAppDlDataResult(payload []byte, format Format) (*AppDlDataResult, error) {
	if format == FormatProtobuf {
		var data msg.DlDataResult
		if err := proto.Unmarshal(payload, &data); err != nil {
			return nil, err
		}
		return &AppDlDataResult{
			DataID:  data.DataId,
			Status:  int(data.Status),
			Message: data.GetMessage(),
		}, nil
	}

	var data AppDlDataResult
	if err := json.Unmarshal(payload, &data); err != nil {
		return nil, err
	}
	return &data, nil
}
