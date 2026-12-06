/*
Package api provides HTTP API functions to access Sylvia-IoT coremgr APIs.

Client is a wrapped HTTP client that is used for Sylvia-IoT `coremgr` APIs with the following
features:
  - Use `client_credentials` grant type to get access token.
  - It is REQUIRED to register `private` clients (with secret).
  - It is RECOMMENDED to use the `service` role for clients, not to use `admin`, `manager` or
    `user` roles.
  - Refresh token automatically to integrate network servers and application servers (or adapters)
    conveniently because they do not need to do multiple operations for one API request.

Here is an example to create a client to access an API:

	import (
		"context"

		"github.com/woofdogtw/sylvia-iot-go/sdk/api"
	)

	func main() {
		opts := api.ClientOptions{
			AuthBase:     "http://localhost:1080/auth",
			CoremgrBase:  "http://localhost:1080/coremgr",
			ClientID:     "ADAPTER_CLIENT_ID",
			ClientSecret: "ADAPTER_CLIENT_SECRET",
		}
		client, _ := api.NewClient(opts)
		statusCode, body, err := client.Request(context.Background(), "GET", "/api/v1/user", nil)
		if err != nil {
			// Handle error.
			// Native and OAuth2 (`*api.Oauth2Error`) errors must be handled here.
		}
		// Handle response.
		// All status code except 401 must be handled here.
		_, _ = statusCode, body
	}

The client uses `NewHTTPClient()` with the connection timeout and the idle read timeout of
`ClientOptions`. The trace context of the context is injected into request headers with the
OpenTelemetry propagator, such as the one set by `telemetry.Init()`.
*/
package api
