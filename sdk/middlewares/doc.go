/*
Package middlewares provides the following Gin middlewares:
  - auth

The authentication middleware by sending the Bearer token to `sylvia-iot-auth`.

Here is an example to wrap the auth middleware and how to get token information:

	import (
		"fmt"

		"github.com/gin-gonic/gin"
		"github.com/woofdogtw/sylvia-iot-go/sdk/middlewares"
	)

	func main() {
		r := gin.Default()
		// Use `api.NewHTTPClient()` with `TLSConfig` for self-signed certificates.
		authUri := "http://localhost:1080/auth/api/v1/auth/tokeninfo"
		r.Use(middlewares.AuthMiddleware(authUri, nil))
		r.GET("/", func(c *gin.Context) {
			_tokenInfo, _ := c.Get(middlewares.TokenInfoKey)
			tokenInfo, _ := _tokenInfo.(*middlewares.FullTokenInfo)
			fmt.Printf("%+v\n", tokenInfo)
			c.AbortWithStatus(204)
		})
		r.Run()
	}
*/
package middlewares
