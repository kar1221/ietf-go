// Package network provides utility for handling the network requests
package network

import (
	"context"
	"sync"
	"time"
)

type TaskPool struct {
	semaphore   chan struct{}
	interval    time.Duration
	mutex       sync.Mutex
	nextStartAt time.Time
}

func NewTaskPool(maxConcurrent int, minInterval time.Duration) *TaskPool {
	if maxConcurrent < 0 {
		maxConcurrent = 1
	}

	return &TaskPool{
		semaphore: make(chan struct{}, maxConcurrent),
		interval:  minInterval,
	}
}

func (p *TaskPool) Schedule(ctx context.Context, fn func() error) error {
	select {
	case p.semaphore <- struct{}{}:

	case <-ctx.Done():
		return ctx.Err()
	}

	defer func() { <-p.semaphore }()

	if err := p.waitTurn(ctx); err != nil {
		return err
	}

	return fn()
}

func (p *TaskPool) waitTurn(ctx context.Context) error {
	p.mutex.Lock()

	now := time.Now()

	if now.After(p.nextStartAt) {
		p.nextStartAt = now
	}

	start := p.nextStartAt
	p.nextStartAt = start.Add(p.interval)

	p.mutex.Unlock()

	duration := start.Sub(now)

	if duration <= 0 {
		return nil
	}

	timer := time.NewTimer(duration)
	defer timer.Stop()

	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
