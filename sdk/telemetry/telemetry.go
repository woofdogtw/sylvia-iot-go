/*
Package telemetry sets up OpenTelemetry tracing with one call.

Other packages of the SDK use the OpenTelemetry API only, so they do nothing without a tracer
provider and a propagator. Call `Init()` to export spans with OTLP over HTTP and propagate the
trace context with W3C `traceparent` headers:

	import (
		"context"

		"github.com/woofdogtw/sylvia-iot-go/sdk/telemetry"
	)

	func main() {
		shutdown, err := telemetry.Init(context.Background(), telemetry.Config{
			Endpoint:    "http://localhost:4318",
			ServiceName: "my-adapter",
		})
		if err != nil {
			// Handle error.
		}
		defer shutdown(context.Background())
	}

HTTP request spans (and other spans except message queues) and message queue spans use separate
sampling ratios. Child spans follow the sampling decisions of their parents.

You can also set up the OpenTelemetry SDK by yourself without this package. The SDK uses the global
tracer provider and the global propagator.
*/
package telemetry

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net/url"
	"strings"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"

	"github.com/woofdogtw/sylvia-iot-go/sdk/internal/otelutil"
)

// Telemetry configuration.
type Config struct {
	// The OTLP HTTP endpoint such as `http://localhost:4318`. Spans are sent to
	// `[Endpoint]/v1/traces`. `Init()` does nothing if this is empty.
	Endpoint string
	// The service name of spans.
	//
	// Default is the OpenTelemetry default `unknown_service:[executable name]`.
	ServiceName string
	// The sampling ratio (0.0 to 1.0) of HTTP request spans and other spans except message queues.
	//
	// Default or `nil` is `1.0`.
	APISampleRatio *float64
	// The sampling ratio (0.0 to 1.0) of message queue spans (producer and consumer spans).
	//
	// Default or `nil` is `0.01`.
	MqSampleRatio *float64
	// Not to propagate the trace context with message queue headers.
	DisableMqPropagation bool
	// TLS configuration of the exporter. Use `nil` for the default configuration.
	TLSConfig *tls.Config
}

// The sampler that uses ratios by span kinds. This is used as the root sampler of the parent-based
// sampler.
type kindSampler struct {
	api sdktrace.Sampler
	mq  sdktrace.Sampler
}

// Default values.
const (
	// Default sampling ratio of HTTP request spans.
	DefAPISampleRatio = 1.0
	// Default sampling ratio of message queue spans.
	DefMqSampleRatio = 0.01
)

// To set up the global tracer provider and the global propagator. Call the returned function to
// flush and stop exporting spans before exiting the process.
//
// This does nothing and returns a no-op function if `Endpoint` is empty.
func Init(ctx context.Context, conf Config) (shutdown func(context.Context) error, err error) {
	if conf.Endpoint == "" {
		return func(context.Context) error { return nil }, nil
	}
	apiRatio, err := ratio(conf.APISampleRatio, DefAPISampleRatio)
	if err != nil {
		return nil, fmt.Errorf("APISampleRatio %w", err)
	}
	mqRatio, err := ratio(conf.MqSampleRatio, DefMqSampleRatio)
	if err != nil {
		return nil, fmt.Errorf("MqSampleRatio %w", err)
	}

	endpoint := strings.TrimRight(conf.Endpoint, "/") + "/v1/traces"
	if u, err := url.Parse(endpoint); err != nil || (u.Scheme != "http" && u.Scheme != "https") ||
		u.Host == "" {
		return nil, errors.New("Endpoint must be an HTTP(S) URL")
	}

	opts := []otlptracehttp.Option{otlptracehttp.WithEndpointURL(endpoint)}
	if conf.TLSConfig != nil {
		opts = append(opts, otlptracehttp.WithTLSClientConfig(conf.TLSConfig.Clone()))
	}
	exporter, err := otlptracehttp.New(ctx, opts...)
	if err != nil {
		return nil, err
	}

	res := resource.Default()
	if conf.ServiceName != "" {
		res, err = resource.Merge(res,
			resource.NewSchemaless(attribute.String("service.name", conf.ServiceName)))
		if err != nil {
			return nil, err
		}
	}

	provider := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exporter),
		sdktrace.WithResource(res),
		sdktrace.WithSampler(sdktrace.ParentBased(kindSampler{
			api: sdktrace.TraceIDRatioBased(apiRatio),
			mq:  sdktrace.TraceIDRatioBased(mqRatio),
		})),
	)
	otel.SetTracerProvider(provider)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	otelutil.SetMqPropagation(!conf.DisableMqPropagation)

	return provider.Shutdown, nil
}

func (s kindSampler) ShouldSample(p sdktrace.SamplingParameters) sdktrace.SamplingResult {
	switch p.Kind {
	case trace.SpanKindProducer, trace.SpanKindConsumer:
		return s.mq.ShouldSample(p)
	}
	return s.api.ShouldSample(p)
}

func (s kindSampler) Description() string {
	return fmt.Sprintf("KindSampler{api:%s,mq:%s}", s.api.Description(), s.mq.Description())
}

// To get the valid ratio or the default value.
func ratio(value *float64, def float64) (float64, error) {
	if value == nil {
		return def, nil
	}
	if *value < 0 || *value > 1 {
		return 0, errors.New("must be 0.0 to 1.0")
	}
	return *value, nil
}
