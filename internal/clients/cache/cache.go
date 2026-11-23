package cache

import (
	"sync"
)

type InMemoryCache[K comparable, V any] struct {
	mutex sync.RWMutex
	items map[K]V
}

func NewInMemoryCache[K comparable, V any]() *InMemoryCache[K, V] {
	return &InMemoryCache[K, V]{
		items: make(map[K]V),
	}
}

func (c *InMemoryCache[K, V]) Set(key K, value V) {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	c.items[key] = value
}

func (c *InMemoryCache[K, V]) Get(key K) (V, bool) {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	value, ok := c.items[key]
	if !ok {
		var zero V
		return zero, false
	}

	return value, true
}
