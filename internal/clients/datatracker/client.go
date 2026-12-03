// Package datatracker handles request to the ietf datatracker website through apis
package datatracker

import (
	"net/http"
	"time"

	"github.com/kar1221/ietf-go/internal/network"
)

type Client struct {
	httpc    *http.Client
	taskPool *network.TaskPool
}

func New() *Client {
	return &Client{
		httpc:    &http.Client{Timeout: 30 * time.Second},
		taskPool: network.NewTaskPool(2, 1*time.Second),
	}
}
