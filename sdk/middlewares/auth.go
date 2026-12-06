package middlewares

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"

	"github.com/woofdogtw/sylvia-iot-go/sdk/api"
	"github.com/woofdogtw/sylvia-iot-go/sdk/constants"
	"github.com/woofdogtw/sylvia-iot-go/sdk/internal/otelutil"
)

// The information contains `GetTokenInfoData` and access token.
type FullTokenInfo struct {
	Token string
	Info  GetTokenInfoData
}

// The user/client information of the token.
type GetTokenInfo struct {
	Data GetTokenInfoData `json:"data"`
}

// User/client information of the token.
type GetTokenInfoData struct {
	UserID   string          `json:"userId"`
	Account  string          `json:"account"`
	Roles    map[string]bool `json:"roles"`
	Name     string          `json:"name"`
	ClientID string          `json:"clientId"`
	Scopes   []string        `json:"scopes"`
}

// Constants.
const (
	TokenInfoKey = "FullTokenInfo"
)

// Generate the Gin authentication middleware.
//   - `authUri` is the token information API of `sylvia-iot-auth`, such as
//     `http://localhost:1080/auth/api/v1/auth/tokeninfo`.
//   - `client` is the HTTP client to request the API. Use `nil` for the client of
//     `api.NewHTTPClient()` with default options.
//
// The trace context of the request context is injected into headers of the API request.
func AuthMiddleware(authUri string, client *http.Client) func(*gin.Context) {
	if client == nil {
		client = api.NewHTTPClient(api.HTTPClientOptions{})
	}

	return func(c *gin.Context) {
		values := c.Request.Header.Values("Authorization")
		if len(values) > 1 {
			abortJSON(c, http.StatusBadRequest, constants.ErrParam,
				"invalid multiple Authorization header")
			return
		}
		token := ""
		if len(values) == 1 {
			token = strings.TrimSpace(values[0])
		}
		if len(token) < 8 || strings.ToLower(token[:7]) != "bearer " {
			abortJSON(c, http.StatusBadRequest, constants.ErrParam, "not bearer token")
			return
		}
		token = strings.TrimSpace(token[7:])

		req, err := http.NewRequestWithContext(c.Request.Context(), http.MethodGet, authUri, nil)
		if err != nil {
			abortJSON(c, http.StatusServiceUnavailable, constants.ErrRsc, err.Error())
			return
		}
		otelutil.InjectHTTP(req)
		req.Header.Set("Authorization", "Bearer "+token)
		res, err := client.Do(req)
		if err != nil {
			abortJSON(c, http.StatusServiceUnavailable, constants.ErrRsc, err.Error())
			return
		}
		defer res.Body.Close()
		body, err := io.ReadAll(res.Body)
		if err != nil {
			abortJSON(c, http.StatusServiceUnavailable, constants.ErrRsc, err.Error())
			return
		}
		if res.StatusCode == http.StatusUnauthorized {
			c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"code": constants.ErrAuth.String()})
			return
		} else if res.StatusCode != http.StatusOK {
			abortJSON(c, http.StatusServiceUnavailable, constants.ErrIntMsg,
				fmt.Sprintf("auth error with status code %d", res.StatusCode))
			return
		}
		var tokenInfo GetTokenInfo
		if err = json.Unmarshal(body, &tokenInfo); err != nil {
			abortJSON(c, http.StatusServiceUnavailable, constants.ErrIntMsg, err.Error())
			return
		}
		c.Set(TokenInfoKey, &FullTokenInfo{
			Token: token,
			Info:  tokenInfo.Data,
		})
		c.Next()
	}
}

// To abort the request with the error response.
func abortJSON(c *gin.Context, status int, code constants.ErrResp, message string) {
	c.AbortWithStatusJSON(status, gin.H{
		"code":    code.String(),
		"message": message,
	})
}
