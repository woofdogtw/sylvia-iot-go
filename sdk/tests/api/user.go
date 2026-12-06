package api

import (
	"context"

	. "github.com/onsi/gomega"

	"github.com/woofdogtw/sylvia-iot-go/sdk/api"
)

func testUserGet() {
	opts := api.ClientOptions{
		AuthBase:     clientAuthBase,
		CoremgrBase:  clientCoremgrBase,
		ClientID:     clientClientID,
		ClientSecret: clientClientSecret,
	}
	client, err := api.NewClient(opts)
	Expect(err).ShouldNot(HaveOccurred())
	Expect(client).ShouldNot(BeNil())

	user, err := api.GetUser(context.Background(), client)
	Expect(err).ShouldNot(HaveOccurred())
	Expect(user).ShouldNot(BeNil())
}

func testUserGetErr() {
	opts := api.ClientOptions{
		AuthBase:     clientAuthBase,
		CoremgrBase:  clientCoremgrBase,
		ClientID:     "error",
		ClientSecret: clientClientSecret,
	}
	client, err := api.NewClient(opts)
	Expect(err).ShouldNot(HaveOccurred())

	_, apiErr := api.GetUser(context.Background(), client)
	Expect(apiErr).Should(HaveOccurred())
	Expect(apiErr.Error()).ShouldNot(BeEmpty())
}

func testUserUpdate() {
	opts := api.ClientOptions{
		AuthBase:     clientAuthBase,
		CoremgrBase:  clientCoremgrBase,
		ClientID:     clientClientID,
		ClientSecret: clientClientSecret,
	}
	client, err := api.NewClient(opts)
	Expect(err).ShouldNot(HaveOccurred())
	Expect(client).ShouldNot(BeNil())

	name := "new name"
	data := api.PatchUserReqData{
		Name: &name,
	}

	err = api.UpdateUser(context.Background(), client, data)
	Expect(err).ShouldNot(HaveOccurred())
}

func testUserUpdateErr() {
	opts := api.ClientOptions{
		AuthBase:     clientAuthBase,
		CoremgrBase:  clientCoremgrBase,
		ClientID:     clientClientID,
		ClientSecret: clientClientSecret,
	}
	client, err := api.NewClient(opts)
	Expect(err).ShouldNot(HaveOccurred())
	Expect(client).ShouldNot(BeNil())

	data := api.PatchUserReqData{}

	err = api.UpdateUser(context.Background(), client, data)
	Expect(err).Should(HaveOccurred())
}
