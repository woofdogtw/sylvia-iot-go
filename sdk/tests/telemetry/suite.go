package telemetry

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"

	. "github.com/onsi/ginkgo"
	. "github.com/onsi/gomega"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
	collector "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/protobuf/proto"

	gmq "github.com/woofdogtw/sylvia-iot-go/general-mq"

	"github.com/woofdogtw/sylvia-iot-go/sdk/internal/otelutil"
	"github.com/woofdogtw/sylvia-iot-go/sdk/telemetry"
)

// The propagator that records keys and values of carriers.
type keysPropagator struct {
	keys   []string
	values []string
}

// The mock OTLP collector that records span names and service names.
type mockCollector struct {
	mutex    sync.Mutex
	paths    []string
	spans    []string
	services []string
}

func Suite() func() {
	return func() {
		Describe("Init()", func() {
			It("Init() without the endpoint", testInitNoEndpoint)
			It("Init() with wrong options", testInitWrong)
			It("Init() and export spans", testInitExport)
			It("message queue header carriers", testMqCarrier)

			AfterEach(func() {
				otel.SetTracerProvider(noop.NewTracerProvider())
				otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator())
				otelutil.SetMqPropagation(true)
			})
		})
	}
}

func (p *keysPropagator) Inject(ctx context.Context, carrier propagation.TextMapCarrier) {
	carrier.Set("key", "value")
}

func (p *keysPropagator) Extract(ctx context.Context,
	carrier propagation.TextMapCarrier) context.Context {
	p.keys = carrier.Keys()
	for _, key := range p.keys {
		p.values = append(p.values, carrier.Get(strings.ToUpper(key)))
	}
	p.values = append(p.values, carrier.Get("not-exist"))
	return ctx
}

func (p *keysPropagator) Fields() []string {
	return []string{"key"}
}

func (m *mockCollector) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	var req collector.ExportTraceServiceRequest
	if err := proto.Unmarshal(body, &req); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	m.mutex.Lock()
	m.paths = append(m.paths, r.URL.Path)
	for _, rs := range req.ResourceSpans {
		for _, attr := range rs.GetResource().GetAttributes() {
			if attr.Key == "service.name" {
				m.services = append(m.services, attr.GetValue().GetStringValue())
			}
		}
		for _, ss := range rs.ScopeSpans {
			for _, span := range ss.Spans {
				m.spans = append(m.spans, span.Name)
			}
		}
	}
	m.mutex.Unlock()
	w.Header().Set("Content-Type", "application/x-protobuf")
	b, _ := proto.Marshal(&collector.ExportTraceServiceResponse{})
	_, _ = w.Write(b)
}

func testInitNoEndpoint() {
	shutdown, err := telemetry.Init(context.Background(), telemetry.Config{})
	Expect(err).ShouldNot(HaveOccurred())
	Expect(shutdown(context.Background())).ShouldNot(HaveOccurred())
	_, isNoop := otel.GetTracerProvider().(noop.TracerProvider)
	Expect(isNoop).Should(BeTrue())
}

func testInitWrong() {
	negative := -0.1
	tooLarge := 1.1
	_, err := telemetry.Init(context.Background(), telemetry.Config{
		Endpoint:       "http://localhost:4318",
		APISampleRatio: &negative,
	})
	Expect(err).Should(HaveOccurred())
	_, err = telemetry.Init(context.Background(), telemetry.Config{
		Endpoint:      "http://localhost:4318",
		MqSampleRatio: &tooLarge,
	})
	Expect(err).Should(HaveOccurred())
	for _, endpoint := range []string{"://", "localhost:4318", "ftp://localhost", "http://"} {
		_, err = telemetry.Init(context.Background(), telemetry.Config{Endpoint: endpoint})
		Expect(err).Should(HaveOccurred(), endpoint)
	}
}

func testInitExport() {
	mock := &mockCollector{}
	server := httptest.NewTLSServer(mock)
	defer server.Close()
	pool := x509.NewCertPool()
	pool.AddCert(server.Certificate())

	zero := 0.0
	shutdown, err := telemetry.Init(context.Background(), telemetry.Config{
		Endpoint:             server.URL + "/",
		ServiceName:          "test-service",
		MqSampleRatio:        &zero,
		DisableMqPropagation: true,
		TLSConfig:            &tls.Config{RootCAs: pool},
	})
	Expect(err).ShouldNot(HaveOccurred())

	tracer := otel.Tracer("test")
	ctx, span := tracer.Start(context.Background(), "api")
	// Children follow the parent even for message queue spans.
	_, child := tracer.Start(ctx, "mq-child", trace.WithSpanKind(trace.SpanKindProducer))
	child.End()
	span.End()
	// Not sampled for the ratio 0.
	_, mqSpan := tracer.Start(context.Background(), "mq", trace.WithSpanKind(trace.SpanKindConsumer))
	mqSpan.End()

	// Propagation of message queues is disabled.
	Expect(otelutil.MqHeaders(ctx)).Should(BeEmpty())
	otelutil.SetMqPropagation(true)
	Expect(otelutil.MqHeaders(ctx)).ShouldNot(BeEmpty())
	Expect(otelutil.MqHeaders(context.Background())).Should(BeEmpty())

	Expect(shutdown(context.Background())).ShouldNot(HaveOccurred())

	mock.mutex.Lock()
	defer mock.mutex.Unlock()
	Expect(mock.paths).ShouldNot(BeEmpty())
	Expect(mock.paths[0]).Should(Equal("/v1/traces"))
	slices.Sort(mock.spans)
	Expect(mock.spans).Should(Equal([]string{"api", "mq-child"}))
	Expect(mock.services).Should(ContainElement("test-service"))
}

// Test carriers of message queue headers with a propagator that reads all keys.
func testMqCarrier() {
	propagator := &keysPropagator{}
	otel.SetTextMapPropagator(propagator)

	headers := []gmq.MsgHeader{{Name: "a", Value: "1"}, {Name: "b", Value: "2"}}
	_, span := otelutil.MqSpan("queue", headers)
	span.End()
	Expect(propagator.keys).Should(Equal([]string{"a", "b"}))
	Expect(propagator.values).Should(Equal([]string{"1", "2", ""}))

	// No headers do not extract.
	propagator.keys = nil
	_, span = otelutil.MqSpan("queue", nil)
	span.End()
	Expect(propagator.keys).Should(BeNil())
}
