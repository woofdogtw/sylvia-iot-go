// Package otelutil provides OpenTelemetry utilities with the OpenTelemetry API only. Without a
// tracer provider and a propagator (such as `telemetry.Init()`), all functions do nothing.
package otelutil

import (
	"context"
	"net/http"
	"strings"
	"sync/atomic"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	gmq "github.com/woofdogtw/sylvia-iot-go/general-mq"
)

// The carrier of message queue headers.
type mqCarrier struct {
	headers []gmq.MsgHeader
}

// The instrumentation scope name of message queue spans.
const mqTracerName = "github.com/woofdogtw/sylvia-iot-go/sdk/mq"

// To disable the trace context propagation of message queues.
var mqPropagationDisabled atomic.Bool

var _ propagation.TextMapCarrier = (*mqCarrier)(nil)

// To enable or disable the trace context propagation of message queues. Default is enabled.
func SetMqPropagation(enabled bool) {
	mqPropagationDisabled.Store(!enabled)
}

// To get the headers that carry the trace context of `ctx` for message queues.
func MqHeaders(ctx context.Context) []gmq.MsgHeader {
	if mqPropagationDisabled.Load() || !trace.SpanContextFromContext(ctx).IsValid() {
		return nil
	}
	carrier := &mqCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	return carrier.headers
}

// To start the consumer span of a received message and continue the trace of the sender. The
// caller MUST end the span.
func MqSpan(queue string, headers []gmq.MsgHeader) (context.Context, trace.Span) {
	ctx := context.Background()
	if len(headers) > 0 {
		ctx = otel.GetTextMapPropagator().Extract(ctx, &mqCarrier{headers: headers})
	}
	return otel.Tracer(mqTracerName).Start(ctx, queue,
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(attribute.String("messaging.destination.name", queue)))
}

// To inject the trace context of the request context into the request headers.
func InjectHTTP(req *http.Request) {
	ctx := req.Context()
	if !trace.SpanContextFromContext(ctx).IsValid() {
		return
	}
	otel.GetTextMapPropagator().Inject(ctx, propagation.HeaderCarrier(req.Header))
}

func (c *mqCarrier) Get(key string) string {
	for _, h := range c.headers {
		if strings.EqualFold(h.Name, key) {
			return h.Value
		}
	}
	return ""
}

func (c *mqCarrier) Set(key string, value string) {
	c.headers = append(c.headers, gmq.MsgHeader{Name: key, Value: value})
}

func (c *mqCarrier) Keys() []string {
	keys := make([]string, 0, len(c.headers))
	for _, h := range c.headers {
		keys = append(keys, h.Name)
	}
	return keys
}
