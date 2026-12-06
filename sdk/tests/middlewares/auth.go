package middlewares

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"

	"github.com/gin-gonic/gin"
	. "github.com/onsi/gomega"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/woofdogtw/sylvia-iot-go/sdk/middlewares"
)

type authTokenBody struct {
	AccessToken string `json:"access_token"`
}

// Pre-registered user/client in sylvia-iot-auth.
const (
	authInfoUserID   = "admin"
	authInfoAccount  = "admin"
	authInfoPassword = "admin"
	authInfoClinet   = "public"
	authInfoRedirect = "http://localhost:1080/auth/oauth2/redirect"
)

// API information.
const (
	authUri     = "http://localhost:1080/auth/api/v1/auth/tokeninfo"
	authUriBase = "http://localhost:1080/auth/oauth2"
)

var (
	testToken string
)

func authTest200() {
	var tokenInfo *middlewares.FullTokenInfo

	engine := gin.New()
	engine.Use(middlewares.AuthMiddleware(authUri, nil))
	engine.GET("/", func(c *gin.Context) {
		info, exist := c.Get(middlewares.TokenInfoKey)
		Expect(exist).Should(BeTrue())
		tokenInfo = info.(*middlewares.FullTokenInfo)

		Expect(tokenInfo.Token).Should(Equal(testToken))
		Expect(tokenInfo.Info.UserID).Should(Equal(authInfoUserID))
		Expect(tokenInfo.Info.Account).Should(Equal(authInfoAccount))
		Expect(tokenInfo.Info.ClientID).Should(Equal(authInfoClinet))

		c.AbortWithStatus(http.StatusNoContent)
	})

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Add("Authorization", "  bearer "+testToken+"  ")
	w := httptest.NewRecorder()
	engine.ServeHTTP(w, req)
	res := w.Result()
	defer res.Body.Close()
	_, err := io.ReadAll(res.Body)
	Expect(err).ShouldNot(HaveOccurred())
	Expect(res.StatusCode).Should(Equal(http.StatusNoContent))
	Expect(tokenInfo).ShouldNot(BeNil())
	Expect(tokenInfo.Token).Should(Equal(testToken))
}

func authTest400() {
	engine := gin.New()
	engine.Use(middlewares.AuthMiddleware(authUri, nil))
	engine.GET("/", func(c *gin.Context) {})

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	w := httptest.NewRecorder()
	engine.ServeHTTP(w, req)
	res := w.Result()
	defer res.Body.Close()
	_, err := io.ReadAll(res.Body)
	Expect(err).ShouldNot(HaveOccurred())
	Expect(res.StatusCode).Should(Equal(http.StatusBadRequest))

	req = httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Add("Authorization", " ")
	w = httptest.NewRecorder()
	engine.ServeHTTP(w, req)
	res = w.Result()
	defer res.Body.Close()
	_, err = io.ReadAll(res.Body)
	Expect(err).ShouldNot(HaveOccurred())
	Expect(res.StatusCode).Should(Equal(http.StatusBadRequest))

	req = httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Add("Authorization", "Basic 123")
	w = httptest.NewRecorder()
	engine.ServeHTTP(w, req)
	res = w.Result()
	defer res.Body.Close()
	_, err = io.ReadAll(res.Body)
	Expect(err).ShouldNot(HaveOccurred())
	Expect(res.StatusCode).Should(Equal(http.StatusBadRequest))

	req = httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Add("Authorization", "Bearer token1")
	req.Header.Add("Authorization", "Bearer token2")
	w = httptest.NewRecorder()
	engine.ServeHTTP(w, req)
	res = w.Result()
	defer res.Body.Close()
	_, err = io.ReadAll(res.Body)
	Expect(err).ShouldNot(HaveOccurred())
	Expect(res.StatusCode).Should(Equal(http.StatusBadRequest))

	req = httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Add("Authorization", "Bearer ")
	w = httptest.NewRecorder()
	engine.ServeHTTP(w, req)
	res = w.Result()
	defer res.Body.Close()
	_, err = io.ReadAll(res.Body)
	Expect(err).ShouldNot(HaveOccurred())
	Expect(res.StatusCode).Should(Equal(http.StatusBadRequest))
}

func authTest401() {
	engine := gin.New()
	engine.Use(middlewares.AuthMiddleware(authUri, nil))
	engine.GET("/", func(c *gin.Context) {})

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Add("Authorization", "Bearer test")
	w := httptest.NewRecorder()
	engine.ServeHTTP(w, req)
	res := w.Result()
	defer res.Body.Close()
	_, err := io.ReadAll(res.Body)
	Expect(err).ShouldNot(HaveOccurred())
	Expect(res.StatusCode).Should(Equal(http.StatusUnauthorized))
}

func authTest503() {
	engine := gin.New()
	engine.Use(middlewares.AuthMiddleware("http://localhost:10811", nil))
	engine.GET("/", func(c *gin.Context) {})

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Add("Authorization", "Bearer test")
	w := httptest.NewRecorder()
	engine.ServeHTTP(w, req)
	res := w.Result()
	defer res.Body.Close()
	_, err := io.ReadAll(res.Body)
	Expect(err).ShouldNot(HaveOccurred())
	Expect(res.StatusCode).Should(Equal(http.StatusServiceUnavailable))
}

func authBeforeAll() {
	gin.SetMode(gin.ReleaseMode)

	testToken = authLogin()
}

// Do POST form data requests for sylvia-iot-auth OAuth2 APIs.
func authDoFormReq(uri string, form url.Values) (status int, res *http.Response, body []byte) {
	client := http.Client{
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	res, err := client.PostForm(uri, form)
	Expect(err).ShouldNot(HaveOccurred())
	defer res.Body.Close()
	body, err = io.ReadAll(res.Body)
	Expect(err).ShouldNot(HaveOccurred())
	return res.StatusCode, res, body
}

// Login and get access token with PKCE.
//
// Reference: https://woofdogtw.github.io/sylvia-iot-core/dev/oauth2.html#using-curl
func authLogin() string {
	verifierBytes := make([]byte, 32)
	_, _ = rand.Read(verifierBytes)
	codeVerifier := base64.RawURLEncoding.EncodeToString(verifierBytes)
	challenge := sha256.Sum256([]byte(codeVerifier))
	codeChallenge := base64.RawURLEncoding.EncodeToString(challenge[:])

	// Post /login
	stateValues := url.Values{
		"response_type":         []string{"code"},
		"client_id":             []string{authInfoClinet},
		"redirect_uri":          []string{authInfoRedirect},
		"code_challenge":        []string{codeChallenge},
		"code_challenge_method": []string{"S256"},
	}
	postLoginBody := url.Values{
		"state":    []string{stateValues.Encode()},
		"account":  []string{authInfoAccount},
		"password": []string{authInfoPassword},
	}
	status, res, body := authDoFormReq(authUriBase+"/login", postLoginBody)
	Expect(status).Should(Equal(http.StatusFound), string(body))
	location := res.Header.Get("location")
	Expect(location).ShouldNot(BeEmpty())
	postLoginResURL, err := url.ParseRequestURI(location)
	Expect(err).ShouldNot(HaveOccurred())
	postLoginResValues, err := url.ParseQuery(postLoginResURL.RawQuery)
	Expect(err).ShouldNot(HaveOccurred())
	Expect(postLoginResValues.Get("session_id")).ShouldNot(BeEmpty())

	// Post /authorize
	postAuthorizeBody := url.Values{
		"response_type":         []string{"code"},
		"client_id":             []string{authInfoClinet},
		"redirect_uri":          []string{authInfoRedirect},
		"allow":                 []string{"yes"},
		"session_id":            []string{postLoginResValues.Get("session_id")},
		"code_challenge":        []string{codeChallenge},
		"code_challenge_method": []string{"S256"},
	}
	status, res, body = authDoFormReq(authUriBase+"/authorize", postAuthorizeBody)
	Expect(status).Should(Equal(http.StatusFound), string(body))
	location = res.Header.Get("location")
	Expect(location).ShouldNot(BeEmpty())
	postAuthorizeResURL, err := url.ParseRequestURI(location)
	Expect(err).ShouldNot(HaveOccurred())
	postAuthorizeResValues, err := url.ParseQuery(postAuthorizeResURL.RawQuery)
	Expect(err).ShouldNot(HaveOccurred())
	Expect(postAuthorizeResValues.Get("code")).ShouldNot(BeEmpty())

	// Post /token
	postTokenBody := url.Values{
		"grant_type":    []string{"authorization_code"},
		"code":          []string{postAuthorizeResValues.Get("code")},
		"client_id":     []string{authInfoClinet},
		"redirect_uri":  []string{authInfoRedirect},
		"code_verifier": []string{codeVerifier},
	}
	status, _, body = authDoFormReq(authUriBase+"/token", postTokenBody)
	Expect(status).Should(Equal(http.StatusOK), string(body))
	var tokenInfo authTokenBody
	err = json.Unmarshal(body, &tokenInfo)
	Expect(err).ShouldNot(HaveOccurred())
	Expect(tokenInfo.AccessToken).ShouldNot(BeEmpty())

	return tokenInfo.AccessToken
}

// Test with a mock auth server for errors, the custom client and the trace context.
func authTestMock() {
	var mutex sync.Mutex
	var traceparents []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mutex.Lock()
		if tp := r.Header.Get("traceparent"); tp != "" {
			traceparents = append(traceparents, tp)
		}
		mutex.Unlock()
		switch r.Header.Get("Authorization") {
		case "Bearer token":
			_, _ = w.Write([]byte(`{"data":{"userId":"user","account":"account",` +
				`"roles":{"admin":true},"name":"name","clientId":"client","scopes":[]}}`))
		case "Bearer invalid":
			_, _ = w.Write([]byte(`{`))
		case "Bearer error":
			w.WriteHeader(http.StatusInternalServerError)
		case "Bearer body":
			w.Header().Set("Content-Length", "10")
			_, _ = w.Write([]byte(`{`))
		default:
			w.WriteHeader(http.StatusUnauthorized)
		}
	}))
	defer server.Close()

	provider := sdktrace.NewTracerProvider(sdktrace.WithSampler(sdktrace.AlwaysSample()))
	otel.SetTracerProvider(provider)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	defer func() {
		otel.SetTracerProvider(noop.NewTracerProvider())
		otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator())
	}()

	called := false
	engine := gin.New()
	engine.Use(middlewares.AuthMiddleware(server.URL, &http.Client{}))
	engine.GET("/", func(c *gin.Context) {
		called = true
		info, exist := c.Get(middlewares.TokenInfoKey)
		Expect(exist).Should(BeTrue())
		tokenInfo := info.(*middlewares.FullTokenInfo)
		Expect(tokenInfo.Token).Should(Equal("token"))
		Expect(tokenInfo.Info.UserID).Should(Equal("user"))
		Expect(tokenInfo.Info.Roles).Should(HaveKeyWithValue("admin", true))
		c.AbortWithStatus(http.StatusNoContent)
	})

	doReq := func(ctx context.Context, token string) int {
		req := httptest.NewRequestWithContext(ctx, http.MethodGet, "/", nil)
		req.Header.Add("Authorization", "Bearer "+token)
		w := httptest.NewRecorder()
		engine.ServeHTTP(w, req)
		return w.Result().StatusCode
	}

	ctx, span := provider.Tracer("test").Start(context.Background(), "test")
	Expect(doReq(ctx, "token")).Should(Equal(http.StatusNoContent))
	span.End()
	Expect(called).Should(BeTrue())
	mutex.Lock()
	Expect(traceparents).Should(HaveLen(1))
	Expect(traceparents[0]).Should(ContainSubstring(span.SpanContext().TraceID().String()))
	mutex.Unlock()

	// The handler must not be called for errors.
	called = false
	Expect(doReq(context.Background(), "unknown")).Should(Equal(http.StatusUnauthorized))
	Expect(doReq(context.Background(), "invalid")).Should(Equal(http.StatusServiceUnavailable))
	Expect(doReq(context.Background(), "error")).Should(Equal(http.StatusServiceUnavailable))
	Expect(doReq(context.Background(), "body")).Should(Equal(http.StatusServiceUnavailable))
	Expect(called).Should(BeFalse())

	// Invalid URI.
	engine = gin.New()
	engine.Use(middlewares.AuthMiddleware(":", nil))
	engine.GET("/", func(c *gin.Context) { called = true })
	Expect(doReq(context.Background(), "token")).Should(Equal(http.StatusServiceUnavailable))
	Expect(called).Should(BeFalse())
}
