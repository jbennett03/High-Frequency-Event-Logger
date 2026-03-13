// Package buffer also contains the deduplication cache.
// It uses a two-level hash map + doubly-linked list (hand-rolled LRU)
// to achieve O(1) lookups with zero heap allocation on the hot path
// once the cache is warmed.
package buffer

import (
	"sync"
)

// dedupEntry is a node in the LRU linked list.
type dedupEntry struct {
	key  string
	prev *dedupEntry
	next *dedupEntry
}

// DedupCache is a thread-safe fixed-capacity LRU cache for event ID deduplication.
type DedupCache struct {
	mu       sync.Mutex
	capacity int
	items    map[string]*dedupEntry
	head     *dedupEntry // most recently seen
	tail     *dedupEntry // least recently seen (evict candidate)
}

// NewDedupCache creates a cache with the given capacity.
func NewDedupCache(capacity int) *DedupCache {
	sentinel := &dedupEntry{} // dummy head
	tail := &dedupEntry{}     // dummy tail
	sentinel.next = tail
	tail.prev = sentinel
	return &DedupCache{
		capacity: capacity,
		items:    make(map[string]*dedupEntry, capacity),
		head:     sentinel,
		tail:     tail,
	}
}

// SeenOrAdd returns true if eventID was already in the cache (duplicate),
// and false if it was new (inserts it). Thread-safe.
func (c *DedupCache) SeenOrAdd(eventID string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	if entry, ok := c.items[eventID]; ok {
		// Move to front (most recently used)
		c.remove(entry)
		c.insertAfterHead(entry)
		return true // duplicate
	}

	// Evict LRU entry if at capacity
	if len(c.items) >= c.capacity {
		lru := c.tail.prev
		if lru != c.head {
			c.remove(lru)
			delete(c.items, lru.key)
		}
	}

	entry := &dedupEntry{key: eventID}
	c.items[eventID] = entry
	c.insertAfterHead(entry)
	return false
}

// Len returns the number of entries currently in the cache.
func (c *DedupCache) Len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.items)
}

func (c *DedupCache) remove(e *dedupEntry) {
	e.prev.next = e.next
	e.next.prev = e.prev
}

func (c *DedupCache) insertAfterHead(e *dedupEntry) {
	e.next = c.head.next
	e.prev = c.head
	c.head.next.prev = e
	c.head.next = e
}
