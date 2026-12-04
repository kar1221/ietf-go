// Package mailarchive handles request to the ietf mailarchive website through apis
// while provides some useful utilities for dealing with the mails
package mailarchive

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/kar1221/ietf-go/internal/clients/cache"
	"github.com/kar1221/ietf-go/internal/logger"
	"github.com/kar1221/ietf-go/internal/network"
)

var log = logger.New("mailarchive")

const (
	BASE          = "https://mailarchive.ietf.org"
	maxRetryDelay = 5 * time.Minute
)

type retryableError struct {
	status int
	after  time.Duration
	url    string
}

func (e retryableError) Error() string {
	return fmt.Sprintf("mailarchive: status %d for %q", e.status, e.url)
}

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

	return ParseMessage(raw, hash)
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
		log.Debug("Mailarchive", "cache key hit: ", cacheKey)
		return DateIndexResult{Entry: cached, DidRedirect: true}, nil
	}

	endPoint := fmt.Sprintf("%s/arch/browse/static/%s/%s", BASE, list, bucket)

	body, err := c.fetchScheduled(ctx, endPoint)
	if err != nil {
		return DateIndexResult{}, err
	}

	redirectURL, redirected := GetRedirectURL(string(body))
	if redirected {
		body, err = c.fetchScheduled(ctx, redirectURL)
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
	const maxAttempts = 5
	backoff := 3 * time.Second

	var last error

	for attempts := range maxAttempts {
		body, err := c.fetchOnce(ctx, endPoint)

		if err == nil {
			return body, nil
		}

		if ctx.Err() != nil {
			return nil, ctx.Err()
		}

		var retry *retryableError
		if !errors.As(err, &retry) {
			return nil, err
		}

		delay := max(backoff, retry.after)
		delay += jitter(delay)

		c.taskPool.Pause(delay)
		c.taskPool.SetIntervalFunc(func(t time.Duration) time.Duration {
			newSec := t.Seconds() * 1.1
			log.Info("rate limit hit, increasing interval", "sec", newSec)
			return time.Duration(newSec)
		})
		log.Info("retrying", "url", endPoint, "status", retry.status, "attempt", attempts+1, "delay", delay)

		backoff *= 2
		last = err
	}

	return nil, fmt.Errorf("mailarchive: %q failed after %d attempts: %w", endPoint, maxAttempts, last)
}

func (c *Client) fetchOnce(ctx context.Context, endPoint string) ([]byte, error) {
	var body []byte

	err := c.taskPool.Schedule(ctx, func() error {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, endPoint, nil)
		if err != nil {
			return err
		}

		req.Header.Set("User-Agent", network.UserAgent)

		res, err := c.httpc.Do(req)
		if err != nil {
			return &retryableError{url: endPoint}
		}
		defer res.Body.Close()

		if res.StatusCode == http.StatusOK {
			b, readErr := io.ReadAll(res.Body)
			body = b
			return readErr
		}

		if res.StatusCode == http.StatusTooManyRequests {
			after, _ := parseRetryAfter(res.Header.Get("Retry-After"), time.Now(), maxRetryDelay)

			log.Debug("Retrying", "after", after.Seconds())

			return &retryableError{status: res.StatusCode, after: after, url: endPoint}
		}

		return fmt.Errorf("mailarchive: status %d for %q", res.StatusCode, endPoint)
	})

	return body, err
}

func parseRetryAfter(value string, now time.Time, maxDelay time.Duration) (time.Duration, bool) {
	value = strings.TrimSpace(value)

	if value == "" {
		return 0, false
	}

	if seconds, err := strconv.ParseInt(value, 10, 64); err == nil {
		if seconds < 0 {
			return 0, false
		}

		if seconds > int64(maxDelay/time.Second) {
			return maxDelay, false
		}

		return time.Duration(seconds) * time.Second, true
	}

	retryTime, err := http.ParseTime(value)
	if err != nil {
		return 0, false
	}

	delay := min(max(retryTime.Sub(now), 0), maxDelay)

	return delay, true
}

func jitter(d time.Duration) time.Duration {
	return time.Duration(rand.Int64N(int64(d/2) + 1))
}
