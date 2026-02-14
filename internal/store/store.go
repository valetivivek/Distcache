package store

import (
	"sync"
	"time"
)

// Item holds a value with optional TTL.
type Item struct {
	Value []byte
	ExpAt int64 // Unix nanos; 0 means no expiry
}

// Store is an in-memory KV store with TTL support.
// All mutations must be deterministic and applied in order (e.g. from Raft log).
type Store struct {
	mu   sync.RWMutex
	data map[string]*Item
}

// New creates a new Store.
func New() *Store {
	return &Store{
		data: make(map[string]*Item),
	}
}

// Set sets a key to value with optional TTL (0 = no expiry).
func (s *Store) Set(key string, value []byte, ttlSeconds int64) {
	s.mu.Lock()
	defer s.mu.Unlock()

	var expAt int64
	if ttlSeconds > 0 {
		expAt = time.Now().UnixNano() + ttlSeconds*int64(time.Second)
	}
	s.data[key] = &Item{Value: append([]byte(nil), value...), ExpAt: expAt}
}

// Get returns value and remaining TTL. Expired keys return found=false.
func (s *Store) Get(key string) (value []byte, found bool, ttlSeconds int64) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	item, ok := s.data[key]
	if !ok {
		return nil, false, 0
	}
	if item.ExpAt > 0 && time.Now().UnixNano() >= item.ExpAt {
		return nil, false, 0
	}
	ttl := int64(0)
	if item.ExpAt > 0 {
		rem := (item.ExpAt - time.Now().UnixNano()) / int64(time.Second)
		if rem > 0 {
			ttl = rem
		}
	}
	return append([]byte(nil), item.Value...), true, ttl
}

// Delete removes a key.
func (s *Store) Delete(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.data, key)
}

// GetForSnapshot returns a copy of the store state for snapshots.
// Used by Raft FSM Snapshot - must be deterministic at snapshot time.
func (s *Store) GetForSnapshot() map[string]*Item {
	s.mu.RLock()
	defer s.mu.RUnlock()

	out := make(map[string]*Item, len(s.data))
	for k, v := range s.data {
		if v.ExpAt > 0 && time.Now().UnixNano() >= v.ExpAt {
			continue // skip expired
		}
		out[k] = &Item{
			Value: append([]byte(nil), v.Value...),
			ExpAt: v.ExpAt,
		}
	}
	return out
}

// RestoreFromSnapshot replaces the store with snapshot data.
func (s *Store) RestoreFromSnapshot(data map[string]*Item) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.data = make(map[string]*Item, len(data))
	for k, v := range data {
		s.data[k] = &Item{
			Value: append([]byte(nil), v.Value...),
			ExpAt: v.ExpAt,
		}
	}
}
