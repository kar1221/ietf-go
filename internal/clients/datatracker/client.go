// Package datatracker handles request to the ietf datatracker website through apis
package datatracker

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/kar1221/ietf-go/internal/network"
)

const (
	BASE          = "https://datatracker.ietf.org"
	maxRetryDelay = 5 * time.Minute
)

type Client struct {
	request *network.Request
}

func New() *Client {
	httpc := &http.Client{Timeout: 30 * time.Second}
	taskPool := network.NewTaskPool(2, 1*time.Second)

	request := network.NewRequest(httpc, taskPool, maxRetryDelay)

	return &Client{
		request: request,
	}
}

func (c *Client) fetchAll[T any](ctx context.Context, firstPath string) ([]T, error) {
	var out []T
	path := &firstPath

	for path != nil {
		page, err := c.fetchJSON[TastypieResponse[T]](ctx, *path)
		if err != nil {
			return nil, err
		}

		out = append(out, page.Objects...)
		path = page.Meta.Next
	}

	return out, nil
}

func (c *Client) fetchJSON[T any](ctx context.Context, path string) (T, error) {
	var out T

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, path, nil)
	if err != nil {
		return out, err
	}

	req.Header.Set("Accept", "application/json")
	req.Header.Set("user-agent", network.UserAgent)

	raw, err := c.request.Fetch(ctx, req)
	if err != nil {
		return out, err
	}

	err = json.Unmarshal(raw, &out)
	if err != nil {
		return out, fmt.Errorf("datatracker: error decoding json: %w", err)
	}

	return out, nil
}
