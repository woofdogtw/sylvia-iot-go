package api

import (
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"time"

	. "github.com/onsi/gomega"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/woofdogtw/sylvia-iot-go/sdk/api"
	"github.com/woofdogtw/sylvia-iot-go/sdk/constants"
)

// The mock of auth and coremgr services.
type mockServer struct {
	mutex sync.Mutex
	// Issued token count.
	tokens int
	// Number of the next API requests to return 401.
	unauthorized int
	// Received `traceparent` headers.
	traceparents []string
	// Received content types of API requests.
	contentTypes []string
}

func (m *mockServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	m.mutex.Lock()
	defer m.mutex.Unlock()

	if tp := r.Header.Get("traceparent"); tp != "" {
		m.traceparents = append(m.traceparents, tp)
	}
	switch r.URL.Path {
	case "/auth/oauth2/token":
		id, secret, ok := r.BasicAuth()
		if !ok || id != "id" || secret != "secret" {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":"invalid_client"}`))
			return
		}
		m.tokens++
		_, _ = w.Write([]byte(`{"access_token":"token"}`))
	case "/coremgr/api/v1/user":
		m.contentTypes = append(m.contentTypes, r.Header.Get("Content-Type"))
		if m.unauthorized > 0 || r.Header.Get("Authorization") != "Bearer token" {
			m.unauthorized--
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

// Test `Request()` with the mock server for the token flow, errors and trace context.
func testHttpReqMock() {
	mock := &mockServer{}
	server := httptest.NewServer(mock)
	defer server.Close()

	client, err := api.NewClient(api.ClientOptions{
		AuthBase:     server.URL + "/auth",
		CoremgrBase:  server.URL + "/coremgr",
		ClientID:     "id",
		ClientSecret: "secret",
	})
	Expect(err).ShouldNot(HaveOccurred())

	// Get the token and retry once for 401.
	statusCode, _, err := client.Request(context.Background(), http.MethodGet, "/api/v1/user", nil)
	Expect(err).ShouldNot(HaveOccurred())
	Expect(statusCode).Should(Equal(http.StatusNoContent))
	mock.mutex.Lock()
	mock.unauthorized = 1
	mock.mutex.Unlock()
	statusCode, _, err = client.Request(context.Background(), http.MethodPatch, "/api/v1/user",
		[]byte(`{}`))
	Expect(err).ShouldNot(HaveOccurred())
	Expect(statusCode).Should(Equal(http.StatusNoContent))
	mock.mutex.Lock()
	Expect(mock.tokens).Should(Equal(2))
	Expect(mock.contentTypes).Should(Equal([]string{"", "application/json", "application/json"}))
	mock.unauthorized = 2
	mock.mutex.Unlock()
	statusCode, _, err = client.Request(context.Background(), http.MethodGet, "/api/v1/user", nil)
	Expect(err).ShouldNot(HaveOccurred())
	Expect(statusCode).Should(Equal(http.StatusUnauthorized))

	// Canceled context.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, _, err = client.Request(ctx, http.MethodGet, "/api/v1/user", nil)
	Expect(errors.Is(err, context.Canceled)).Should(BeTrue())

	// Invalid method.
	_, _, err = client.Request(context.Background(), "BAD METHOD", "/api/v1/user", nil)
	Expect(err).Should(HaveOccurred())

	// Trace context.
	provider := sdktrace.NewTracerProvider(sdktrace.WithSampler(sdktrace.AlwaysSample()))
	otel.SetTracerProvider(provider)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	defer func() {
		otel.SetTracerProvider(noop.NewTracerProvider())
		otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator())
	}()
	client, err = api.NewClient(api.ClientOptions{
		AuthBase:     server.URL + "/auth",
		CoremgrBase:  server.URL + "/coremgr",
		ClientID:     "id",
		ClientSecret: "secret",
	})
	Expect(err).ShouldNot(HaveOccurred())
	ctx, span := provider.Tracer("test").Start(context.Background(), "test")
	statusCode, _, err = client.Request(ctx, http.MethodGet, "/api/v1/user", nil)
	span.End()
	Expect(err).ShouldNot(HaveOccurred())
	Expect(statusCode).Should(Equal(http.StatusNoContent))
	mock.mutex.Lock()
	Expect(mock.traceparents).Should(HaveLen(2)) // token and API.
	for _, tp := range mock.traceparents {
		Expect(tp).Should(ContainSubstring(span.SpanContext().TraceID().String()))
	}
	mock.mutex.Unlock()

	// OAuth2 errors.
	client, err = api.NewClient(api.ClientOptions{
		AuthBase:     server.URL + "/auth",
		CoremgrBase:  server.URL + "/coremgr",
		ClientID:     "id",
		ClientSecret: "wrong",
	})
	Expect(err).ShouldNot(HaveOccurred())
	_, _, err = client.Request(context.Background(), http.MethodGet, "/api/v1/user", nil)
	var oauth2Err *api.Oauth2Error
	Expect(errors.As(err, &oauth2Err)).Should(BeTrue())
	Expect(oauth2Err.ErrorCode).Should(Equal("invalid_client"))

	// Invalid token responses.
	for _, body := range []string{"{", `{"access_token":1}`} {
		invalid := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/auth/oauth2/token" && body == "{" {
				w.WriteHeader(http.StatusBadRequest)
			}
			_, _ = w.Write([]byte(body))
		}))
		client, err = api.NewClient(api.ClientOptions{
			AuthBase:    invalid.URL + "/auth",
			CoremgrBase: invalid.URL + "/coremgr",
		})
		Expect(err).ShouldNot(HaveOccurred())
		_, _, err = client.Request(context.Background(), http.MethodGet, "/api/v1/user", nil)
		Expect(err).Should(HaveOccurred())
		invalid.Close()
	}
}

// Test the connection timeout and the idle read timeout of `NewHTTPClient()`.
func testHttpClientTimeout() {
	const timeout = 200 * time.Millisecond

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		flusher := w.(http.Flusher)
		switch r.URL.Path {
		case "/header":
			// Wait longer than the timeout before sending headers.
			time.Sleep(2 * timeout)
			w.WriteHeader(http.StatusOK)
		case "/body":
			// Wait longer than the timeout between two writes.
			_, _ = w.Write([]byte("a"))
			flusher.Flush()
			time.Sleep(2 * timeout)
			_, _ = w.Write([]byte("b"))
		case "/slow":
			// The total time is longer than the timeout but each interval is shorter.
			for i := 0; i < 5; i++ {
				_, _ = w.Write([]byte("a"))
				flusher.Flush()
				time.Sleep(timeout / 4)
			}
		}
	}))
	defer server.Close()

	client := api.NewHTTPClient(api.HTTPClientOptions{
		ConnectTimeoutMS: uint64(timeout.Milliseconds()),
		ReadTimeoutMS:    uint64(timeout.Milliseconds()),
	})

	_, err := client.Get(server.URL + "/header")
	Expect(err).Should(HaveOccurred())
	var netErr net.Error
	Expect(errors.As(err, &netErr) && netErr.Timeout()).Should(BeTrue())

	res, err := client.Get(server.URL + "/body")
	Expect(err).ShouldNot(HaveOccurred())
	_, err = io.ReadAll(res.Body)
	res.Body.Close()
	Expect(errors.Is(err, api.ErrReadTimeout)).Should(BeTrue())
	Expect(errors.As(err, &netErr) && netErr.Timeout()).Should(BeTrue())
	Expect(err.Error()).Should(Equal("read timeout"))
	Expect(netErr.Temporary()).Should(BeTrue())

	res, err = client.Get(server.URL + "/slow")
	Expect(err).ShouldNot(HaveOccurred())
	body, err := io.ReadAll(res.Body)
	res.Body.Close()
	Expect(err).ShouldNot(HaveOccurred())
	Expect(string(body)).Should(Equal("aaaaa"))

	// Connection errors.
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	Expect(err).ShouldNot(HaveOccurred())
	addr := listener.Addr().String()
	listener.Close()
	_, err = client.Get("http://" + addr)
	Expect(err).Should(HaveOccurred())

	// Default values.
	client = api.NewHTTPClient(api.HTTPClientOptions{})
	res, err = client.Get(server.URL + "/slow")
	Expect(err).ShouldNot(HaveOccurred())
	res.Body.Close()
}

// Test `NewHTTPClient()` with TLS configurations.
func testHttpClientTLS() {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	// Not trusted.
	client := api.NewHTTPClient(api.HTTPClientOptions{})
	_, err := client.Get(server.URL)
	Expect(err).Should(HaveOccurred())
	Expect(strings.Contains(err.Error(), "certificate")).Should(BeTrue())

	// Trusted.
	pool := x509.NewCertPool()
	pool.AddCert(server.Certificate())
	tlsConfig := server.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
	tlsConfig.RootCAs = pool
	client = api.NewHTTPClient(api.HTTPClientOptions{TLSConfig: tlsConfig})
	res, err := client.Get(server.URL)
	Expect(err).ShouldNot(HaveOccurred())
	res.Body.Close()
	Expect(res.StatusCode).Should(Equal(http.StatusNoContent))

	apiClient, err := api.NewClient(api.ClientOptions{
		AuthBase:    server.URL,
		CoremgrBase: server.URL,
		TLSConfig:   tlsConfig,
	})
	Expect(err).ShouldNot(HaveOccurred())
	_, _, err = apiClient.Request(context.Background(), http.MethodGet, "/", nil)
	Expect(err).Should(HaveOccurred()) // The token response is not JSON.
}

// Test `GetUser()` and `UpdateUser()` with the mock server for invalid responses.
func testUserMock() {
	var mutex sync.Mutex
	var status int
	var body string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/auth/oauth2/token" {
			_, _ = w.Write([]byte(`{"access_token":"token"}`))
			return
		}
		mutex.Lock()
		defer mutex.Unlock()
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	defer server.Close()
	setRes := func(s int, b string) {
		mutex.Lock()
		status, body = s, b
		mutex.Unlock()
	}

	client, err := api.NewClient(api.ClientOptions{
		AuthBase:    server.URL + "/auth",
		CoremgrBase: server.URL + "/coremgr",
	})
	Expect(err).ShouldNot(HaveOccurred())
	ctx := context.Background()

	// Valid user data with the verified time.
	const user = `{"data":{"userId":"id","account":"account","createdAt":"%s",` +
		`"modifiedAt":"%s","verifiedAt":"%s","roles":{},"name":"name","info":{}}}`
	const t = "2026-12-06T01:02:03.456Z"
	setRes(http.StatusOK, fmt.Sprintf(user, t, t, t))
	data, apiErr := api.GetUser(ctx, client)
	Expect(apiErr).Should(BeNil())
	Expect(data.UserID).Should(Equal("id"))
	Expect(data.VerifiedAt.UnixMilli()).Should(Equal(data.CreatedAt.UnixMilli()))

	// Error responses.
	setRes(http.StatusBadRequest, `{"code":"err_param","message":"message"}`)
	_, apiErr = api.GetUser(ctx, client)
	Expect(apiErr).ShouldNot(BeNil())
	Expect(apiErr.Code).Should(Equal("err_param"))
	Expect(apiErr.Message).Should(Equal("message"))
	apiErr = api.UpdateUser(ctx, client, api.PatchUserReqData{})
	Expect(apiErr).ShouldNot(BeNil())
	Expect(apiErr.Code).Should(Equal("err_param"))

	// Invalid error responses.
	setRes(http.StatusBadRequest, `{`)
	_, apiErr = api.GetUser(ctx, client)
	Expect(apiErr).ShouldNot(BeNil())
	Expect(apiErr.Code).Should(Equal(constants.ErrUnknown.String()))
	apiErr = api.UpdateUser(ctx, client, api.PatchUserReqData{})
	Expect(apiErr).ShouldNot(BeNil())
	Expect(apiErr.Code).Should(Equal(constants.ErrUnknown.String()))

	// Invalid user data.
	for _, b := range []string{
		`{`,
		fmt.Sprintf(user, "time", t, t),
		fmt.Sprintf(user, t, "time", t),
		fmt.Sprintf(user, t, t, "time"),
	} {
		setRes(http.StatusOK, b)
		_, apiErr = api.GetUser(ctx, client)
		Expect(apiErr).ShouldNot(BeNil(), b)
		Expect(apiErr.Code).Should(Equal(constants.ErrUnknown.String()))
	}

	// Invalid request data.
	apiErr = api.UpdateUser(ctx, client, api.PatchUserReqData{
		Info: map[string]any{"key": func() {}},
	})
	Expect(apiErr).ShouldNot(BeNil())
	Expect(apiErr.Code).Should(Equal(constants.ErrRsc.String()))

	// Request errors.
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	apiErr = api.UpdateUser(canceled, client, api.PatchUserReqData{})
	Expect(apiErr).ShouldNot(BeNil())
	Expect(apiErr.Code).Should(Equal(constants.ErrRsc.String()))
}
