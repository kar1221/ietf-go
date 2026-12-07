package network

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/kar1221/ietf-go/internal/logger"
)

var log = logger.New("network")

type RetryPolicy struct {
	MaxAttempt int
	BaseDelay  time.Duration
	MaxDelay   time.Duration
}

func DefaultRetryPolicy() RetryPolicy {
	return RetryPolicy{
		MaxAttempt: 5,
		BaseDelay:  3 * time.Second,
		MaxDelay:   5 * time.Minute,
	}
}

type Fetcher struct {
	httpc     *http.Client
	taskPool  *TaskPool
	policy    RetryPolicy
	userAgent string
}

type retryableError struct {
	status int
	after  time.Duration
	url    string
}

func (e retryableError) Error() string {
	return fmt.Sprintf("network: %s: status %d", e.url, e.status)
}

func NewFetcher(httpc *http.Client, taskPool *TaskPool, policy RetryPolicy, userAgent string) *Fetcher {
	if policy.MaxAttempt <= 0 {
		policy.MaxAttempt = 1
	}

	if policy.BaseDelay < 0 {
		policy.BaseDelay = 0
	}

	if policy.MaxDelay < policy.BaseDelay {
		policy.MaxDelay = policy.BaseDelay
	}

	return &Fetcher{
		httpc:     httpc,
		taskPool:  taskPool,
		policy:    policy,
		userAgent: userAgent,
	}
}

func (f *Fetcher) Fetch(ctx context.Context, req *http.Request) ([]byte, error) {
	if req.Header.Get("User-Agent") == "" {
		req.Header.Set("User-Agent", f.userAgent)
	}

	delay := f.policy.BaseDelay
	var last error

	for attempt := 1; attempt <= f.policy.MaxAttempt; attempt++ {
		body, err := f.fetchOnce(ctx, req)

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

		last = err
		if attempt == f.policy.MaxAttempt {
			break
		}

		wait := max(delay, retry.after)
		wait += jitter(wait)

		f.taskPool.Pause(wait)

		log.Error(fmt.Sprintf("Rate limit hit for url: %q", req.URL.Path))

		log.Warn("rate limited",
			"url", req.URL.Redacted(),
			"status", retry.status,
			"attempt", attempt,
			"retry_after", retry.after,
			"delay", wait)

		delay = min(delay*2, f.policy.MaxDelay)
	}

	return nil, fmt.Errorf("network: %q failed after %d attempts: %w",
		req.URL.Redacted(), f.policy.MaxAttempt, last)
}

func (f *Fetcher) fetchOnce(ctx context.Context, req *http.Request) ([]byte, error) {
	var body []byte

	err := f.taskPool.Schedule(ctx, func() error {
		res, err := f.httpc.Do(req)
		if err != nil {
			return err
		}

		defer func() {
			_ = res.Body.Close()
		}()

		switch res.StatusCode {
		case http.StatusTooManyRequests:
			after := parseRetryAfter(res.Header.Get("Retry-After"), time.Now(), f.policy.MaxDelay)

			return &retryableError{
				status: res.StatusCode,
				after:  after,
				url:    req.URL.Redacted(),
			}
		case http.StatusOK:
			b, readErr := io.ReadAll(res.Body)
			body = b
			return readErr
		default:
			return fmt.Errorf("network: status %d for %q", res.StatusCode, req.URL.Path)
		}
	})
	if err != nil {
		return nil, err
	}

	return body, nil
}

func parseRetryAfter(value string, now time.Time, maxDelay time.Duration) time.Duration {
	value = strings.TrimSpace(value)

	if value == "" {
		return 0
	}

	if seconds, err := strconv.ParseInt(value, 10, 64); err == nil {
		if seconds < 0 {
			return 0
		}

		if seconds > int64(maxDelay/time.Second) {
			return maxDelay
		}

		return time.Duration(seconds) * time.Second
	}

	retryTime, err := http.ParseTime(value)
	if err != nil {
		return 0
	}

	delay := min(max(retryTime.Sub(now), 0), maxDelay)

	return delay
}

func jitter(d time.Duration) time.Duration {
	return time.Duration(rand.Int64N(int64(d/2) + 1))
}
