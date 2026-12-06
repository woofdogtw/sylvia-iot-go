package api

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/woofdogtw/sylvia-iot-go/sdk/internal/otelutil"
)

// The HTTP client to request Sylvia-IoT APIs. With this client, you do not need to handle 401
// refresh token flow.
type Client struct {
	// The underlying HTTP client instance.
	client *http.Client
	// `sylvia-iot-auth` base path.
	authBase string
	// `sylvia-iot-coremgr` base path.
	coremgrBase string
	// Client ID.
	clientID string
	// Client secret.
	clientSecret string
	// The access token.
	accessToken string
	// Mutex for access token.
	mutex sync.RWMutex
}

// Options of the HTTP client [`Client`] that contains OAuth2 information.
type ClientOptions struct {
	// `sylvia-iot-auth` base path with scheme. For example `http://localhost:1080/auth`
	AuthBase string
	// `sylvia-iot-coremgr` base path with scheme. For example `http://localhost:1080/coremgr`
	CoremgrBase string
	// Client ID.
	ClientID string
	// Client secret.
	ClientSecret string
	// Connection timeout in milliseconds. See `HTTPClientOptions`.
	//
	// Default or zero value is `10000`.
	ConnectTimeoutMS uint64
	// Idle timeout in milliseconds between two reads. See `HTTPClientOptions`.
	//
	// Default or zero value is `30000`.
	ReadTimeoutMS uint64
	// TLS configuration. Use `nil` for the default configuration.
	TLSConfig *tls.Config
}

// Options of `NewHTTPClient()`.
type HTTPClientOptions struct {
	// Connection timeout in milliseconds. This is applied to both the TCP connection and the TLS
	// handshake.
	//
	// Default or zero value is `10000`.
	ConnectTimeoutMS uint64
	// Idle timeout in milliseconds between two reads. This is applied to waiting for the response
	// headers and each read of the response body, not the whole request.
	//
	// Default or zero value is `30000`.
	ReadTimeoutMS uint64
	// TLS configuration. Use `nil` for the default configuration.
	TLSConfig *tls.Config
}

// The OAuth2 error response.
type Oauth2Error struct {
	// Error code.
	ErrorCode string `json:"error"`
	// Detail message.
	ErrorMessage string `json:"error_message,omitempty"`
}

// The Sylvia-IoT API error response.
type ApiError struct {
	// Error code.
	Code string `json:"code"`
	// Detail message.
	Message string `json:"message,omitempty"`
}

// Response from OAuth2 token API.
type oauth2TokenRes struct {
	AccessToken string `json:"access_token"`
}

// The transport to apply the idle timeout between reads of the response body.
type idleTimeoutTransport struct {
	base    http.RoundTripper
	timeout time.Duration
}

// The response body with the idle timeout between reads.
type idleTimeoutBody struct {
	body   io.ReadCloser
	ctx    context.Context
	cancel context.CancelCauseFunc
	timer  *time.Timer
	// The idle timeout.
	timeout time.Duration
}

// The error of the read timeout.
type readTimeoutError struct{}

// Default values.
const (
	// Default connection timeout in milliseconds.
	DefConnectTimeoutMS = 10000
	// Default read timeout in milliseconds.
	DefReadTimeoutMS = 30000
)

// The error of the idle timeout between two reads. It is a `net.Error` with `Timeout() == true`.
var ErrReadTimeout error = readTimeoutError{}

var _ error = (*Oauth2Error)(nil)
var _ error = (*ApiError)(nil)
var _ net.Error = readTimeoutError{}

// Create an instance.
func NewClient(opts ClientOptions) (*Client, error) {
	return &Client{
		client: NewHTTPClient(HTTPClientOptions{
			ConnectTimeoutMS: opts.ConnectTimeoutMS,
			ReadTimeoutMS:    opts.ReadTimeoutMS,
			TLSConfig:        opts.TLSConfig,
		}),
		authBase:     opts.AuthBase,
		coremgrBase:  opts.CoremgrBase,
		clientID:     opts.ClientID,
		clientSecret: opts.ClientSecret,
	}, nil
}

// Execute a Sylvia-IoT API request.
//   - `apiPath` is the relative path (of the coremgr base) the API with query string.
//     For example: `/api/v1/user/list?contains=word`, the client will do a request with
//     `http://coremgr-host/coremgr/api/v1/user/list?contains=word` URL.
//   - `body` MUST be JSON format.
//
// Errors of the OAuth2 token API are returned as `*Oauth2Error`. The trace context of `ctx` is
// injected into request headers.
func (c *Client) Request(
	ctx context.Context,
	method string,
	apiPath string,
	body []byte,
) (statusCode int, resBody []byte, err error) {
	url := c.coremgrBase + apiPath
	for retry := 1; ; retry-- {
		token := c.getAccessToken()
		if token == "" {
			token, err = c.authToken(ctx)
			if err != nil {
				return 0, nil, err
			}
		}
		var bodyReader io.Reader
		if body != nil {
			bodyReader = bytes.NewReader(body)
		}
		req, err := http.NewRequestWithContext(ctx, method, url, bodyReader)
		if err != nil {
			return 0, nil, err
		}
		otelutil.InjectHTTP(req)
		req.Header.Set("Authorization", "Bearer "+token)
		if body != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		statusCode, resBody, err := c.do(req)
		if err != nil {
			return 0, nil, err
		}
		if statusCode != http.StatusUnauthorized || retry <= 0 {
			return statusCode, resBody, nil
		}
		c.mutex.Lock()
		if c.accessToken == token {
			c.accessToken = ""
		}
		c.mutex.Unlock()
	}
}

// To do the request and read the response body.
func (c *Client) do(req *http.Request) (int, []byte, error) {
	res, err := c.client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	if err != nil {
		return 0, nil, err
	}
	return res.StatusCode, body, nil
}

func (c *Client) getAccessToken() string {
	c.mutex.RLock()
	defer c.mutex.RUnlock()
	return c.accessToken
}

// To authorize the client and get the access token.
func (c *Client) authToken(ctx context.Context) (string, error) {
	body := url.Values{"grant_type": []string{"client_credentials"}}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.authBase+"/oauth2/token",
		strings.NewReader(body.Encode()))
	if err != nil {
		return "", err
	}
	otelutil.InjectHTTP(req)
	req.SetBasicAuth(url.QueryEscape(c.clientID), url.QueryEscape(c.clientSecret))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	statusCode, resBody, err := c.do(req)
	if err != nil {
		return "", err
	}
	if statusCode != http.StatusOK {
		var oauth2Err Oauth2Error
		if err = json.Unmarshal(resBody, &oauth2Err); err != nil {
			return "", err
		}
		return "", &oauth2Err
	}
	var tokenRes oauth2TokenRes
	if err = json.Unmarshal(resBody, &tokenRes); err != nil {
		return "", err
	}
	c.mutex.Lock()
	c.accessToken = tokenRes.AccessToken
	c.mutex.Unlock()

	return tokenRes.AccessToken, nil
}

func (e *Oauth2Error) Error() string {
	return fmt.Sprintf("error: %s, error_message: %s", e.ErrorCode, e.ErrorMessage)
}

func (e *ApiError) Error() string {
	return fmt.Sprintf("code: %s, message: %s", e.Code, e.Message)
}

// To create an HTTP client with the connection timeout and the idle read timeout. The trace context
// is not injected automatically. Use `otelhttp` or inject it by yourself if needed.
func NewHTTPClient(opts HTTPClientOptions) *http.Client {
	if opts.ConnectTimeoutMS == 0 {
		opts.ConnectTimeoutMS = DefConnectTimeoutMS
	}
	if opts.ReadTimeoutMS == 0 {
		opts.ReadTimeoutMS = DefReadTimeoutMS
	}
	connectTimeout := time.Duration(opts.ConnectTimeoutMS) * time.Millisecond
	readTimeout := time.Duration(opts.ReadTimeoutMS) * time.Millisecond

	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.DialContext = (&net.Dialer{Timeout: connectTimeout, KeepAlive: 30 * time.Second}).DialContext
	transport.TLSHandshakeTimeout = connectTimeout
	transport.ResponseHeaderTimeout = readTimeout
	if opts.TLSConfig != nil {
		transport.TLSClientConfig = opts.TLSConfig.Clone()
	}
	return &http.Client{
		Transport: &idleTimeoutTransport{base: transport, timeout: readTimeout},
	}
}

func (t *idleTimeoutTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	ctx, cancel := context.WithCancelCause(req.Context())
	res, err := t.base.RoundTrip(req.WithContext(ctx))
	if err != nil {
		cancel(nil)
		return nil, err
	}
	timer := time.AfterFunc(t.timeout, func() { cancel(ErrReadTimeout) })
	timer.Stop()
	res.Body = &idleTimeoutBody{
		body:    res.Body,
		ctx:     ctx,
		cancel:  cancel,
		timer:   timer,
		timeout: t.timeout,
	}
	return res, nil
}

func (b *idleTimeoutBody) Read(p []byte) (int, error) {
	b.timer.Reset(b.timeout)
	n, err := b.body.Read(p)
	b.timer.Stop()
	if err != nil && errors.Is(context.Cause(b.ctx), ErrReadTimeout) {
		return n, ErrReadTimeout
	}
	return n, err
}

func (b *idleTimeoutBody) Close() error {
	b.timer.Stop()
	err := b.body.Close()
	b.cancel(nil)
	return err
}

func (readTimeoutError) Error() string   { return "read timeout" }
func (readTimeoutError) Timeout() bool   { return true }
func (readTimeoutError) Temporary() bool { return true }
