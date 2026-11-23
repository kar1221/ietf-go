package mailarchive

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"time"

	"github.com/kar1221/ietf/internal/clients/cache"
	"github.com/kar1221/ietf/internal/network"
)

const BASE = "https://mailarchive.ietf.org"

type Client struct {
	httpc    *http.Client
	taskPool *network.TaskPool
	cache    *cache.InMemoryCache[string, []IndexEntry]
}

func New() *Client {
	return &Client{
		httpc:    &http.Client{Timeout: 30 * time.Second},
		taskPool: network.NewTaskPool(2, 2*time.Second),
		cache:    cache.NewInMemoryCache[string, []IndexEntry](),
	}
}

func (c *Client) FetchMailMessageByHash(ctx context.Context, list, hash string) (MailMessage, error) {
	endpoint := fmt.Sprintf("%s/arch/msg/%s/%s/download", BASE, list, hash)

	raw, err := c.fetchScheduled(ctx, endpoint)
	if err != nil {
		return MailMessage{}, err
	}

	return parseMessage(raw, hash)
}

func (c *Client) FetchMessagesCount(ctx context.Context, list, start, end string) (int, error) {
	if end != "" && start == "" {
		return 0, fmt.Errorf("mailarchive: `start` must be provided while `end` is present")
	}

	endPoint := fmt.Sprintf("%s/api/v1/stats/msg_counts/?list=%s", BASE, list)
	if start != "" {
		endPoint += "&start=" + start
	}

	if end != "" {
		endPoint += "&end=" + end
	}

	body, err := c.fetchScheduled(ctx, endPoint)
	if err != nil {
		return 0, err
	}

	var payload struct {
		MsgCounts map[string]int `json:"msg_counts"`
	}

	if err := json.Unmarshal(body, &payload); err != nil {
		return 0, fmt.Errorf("mailarchive: decode msg_counts for %s: %w", endPoint, err)
	}

	return payload.MsgCounts[list], nil
}

func (c *Client) FetchDateIndexByBucket(ctx context.Context, list, bucket string) (DateIndexResult, error) {
	year := bucket[:4]
	cacheKey := list + "/" + year

	if cached, ok := c.cache.Get(cacheKey); ok {
		log.Printf("Date index cache hit: %q\n", cacheKey)
		return DateIndexResult{Entry: cached, DidRedirect: true}, nil
	}

	endPoint := fmt.Sprintf("%s/arch/browse/static/%s/%s", BASE, list, bucket)

	body, err := c.fetchScheduled(ctx, endPoint)
	if err != nil {
		return DateIndexResult{}, err
	}

	redirectUrl, redirected := GetRedirectUrl(string(body))
	if redirected {
		body, err = c.fetchScheduled(ctx, redirectUrl)
		if err != nil {
			return DateIndexResult{}, err
		}
	}

	entries, err := ParseDateIndex(string(body))
	if err != nil {
		return DateIndexResult{}, err
	}

	if redirected && len(entries) > 0 {
		c.cache.Set(cacheKey, entries)
	}

	return DateIndexResult{Entry: entries, DidRedirect: redirected}, nil

}

func (c *Client) fetchScheduled(ctx context.Context, endPoint string) ([]byte, error) {
	var body []byte

	err := c.taskPool.Schedule(ctx, func() error {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, endPoint, nil)
		if err != nil {
			return err
		}

		req.Header.Set("User-Agent", network.UserAgent)

		res, err := c.httpc.Do(req)
		if err != nil {
			return err
		}
		defer res.Body.Close()

		if res.StatusCode != http.StatusOK {
			return fmt.Errorf("mailarchive: status %d for %q", res.StatusCode, endPoint)
		}

		var readErr error
		body, readErr = io.ReadAll(res.Body)

		return readErr
	})

	if err != nil {
		return nil, err
	}

	return body, nil
}
