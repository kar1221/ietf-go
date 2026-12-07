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
	if maxConcurrent <= 0 {
		maxConcurrent = 1
	}

	return &TaskPool{
		semaphore: make(chan struct{}, maxConcurrent),
		interval:  minInterval,
	}
}

func (p *TaskPool) Pause(d time.Duration) {
	p.mutex.Lock()
	defer p.mutex.Unlock()

	until := time.Now().Add(d)

	if until.After(p.nextStartAt) {
		p.nextStartAt = until
	}
}

func (p *TaskPool) SetInterval(interval time.Duration) bool {
	if interval < 0 {
		return false
	}

	p.mutex.Lock()
	p.interval = interval
	p.mutex.Unlock()

	return true
}

func (p *TaskPool) SetIntervalFunc(fn func(t time.Duration) time.Duration) bool {
	p.mutex.Lock()
	defer p.mutex.Unlock()

	interval := fn(p.interval)

	if interval < 0 {
		return false
	}

	p.interval = interval

	return true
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
	for {
		p.mutex.Lock()

		now := time.Now()

		if now.After(p.nextStartAt) {
			p.nextStartAt = now.Add(p.interval)
			p.mutex.Unlock()
			return nil
		}

		delay := p.nextStartAt.Sub(now)
		p.mutex.Unlock()

		timer := time.NewTimer(delay)

		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		}
	}
}
