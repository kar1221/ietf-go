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


type Fetcher struct {
	httpc     *http.Client
	taskPool  *TaskPool
	policy    RetryPolicy
	userAgent string
}

type retryableError struct {
	status int
	after  time.Duration
}

func (e retryableError) Error() string {
	return fmt.Sprintf("status %d", e.status)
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

	for i := range 5 {
		body, err := r.fetchOnce(ctx, req)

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

		log.Error(fmt.Sprintf("Rate limit hit for url: %q", req.URL.Path))

		delay := max(backoff, retry.after)
		delay += jitter(delay)

		r.taskPool.Pause(delay)
		r.taskPool.SetIntervalFunc(func(t time.Duration) time.Duration {
			newSec := t.Seconds() + 1
			log.Info("rate limit hit, increasing interval", "sec", newSec)
			return time.Duration(newSec)
		})
		log.Info("retrying", "url", req.URL.Path, "status", retry.status, "attempt", i+1, "delay", delay)

		backoff *= 2
		last = err
	}

	return nil, fmt.Errorf("network: %q failed after %d attempts: %w", req.URL.Path, 5, last)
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

		if res.StatusCode == http.StatusTooManyRequests {
			after := r.parseRetryAfter(res.Header.Get("Retry-After"), time.Now())

			return &retryableError{status: res.StatusCode, after: after}
		}

		if res.StatusCode == http.StatusOK {
			b, readErr := io.ReadAll(res.Body)
			body = b
			return readErr
		}

		return fmt.Errorf("network: status %d for %q", res.StatusCode, req.URL.Path)
	})
	if err != nil {
		return nil, err
	}

	return body, nil
}

func (r *Request) parseRetryAfter(value string, now time.Time) time.Duration {
	value = strings.TrimSpace(value)

	if value == "" {
		return 0
	}

	if seconds, err := strconv.ParseInt(value, 10, 64); err == nil {
		if seconds < 0 {
			return 0
		}

		if seconds > int64(r.maxDelay/time.Second) {
			return r.maxDelay
		}

		return time.Duration(seconds) * time.Second
	}

	retryTime, err := http.ParseTime(value)
	if err != nil {
		return 0
	}

	delay := min(max(retryTime.Sub(now), 0), r.maxDelay)

	return delay
}

func jitter(d time.Duration) time.Duration {
	return time.Duration(rand.Int64N(int64(d/2) + 1))
}
