package raft

import (
	"bytes"
	"encoding/json"
	"io"

	"github.com/distcache/distcache/internal/store"
	hashicorpraft "github.com/hashicorp/raft"
)

// snapshot implements hashicorpraft.FSMSnapshot.
type snapshot struct {
	data map[string]*store.Item
}

func newSnapshot(data map[string]*store.Item) (hashicorpraft.FSMSnapshot, error) {
	return &snapshot{data: data}, nil
}

// Persist writes the snapshot to the given sink.
func (s *snapshot) Persist(sink hashicorpraft.SnapshotSink) error {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	if err := enc.Encode(s.data); err != nil {
		sink.Cancel()
		return err
	}
	if _, err := sink.Write(buf.Bytes()); err != nil {
		sink.Cancel()
		return err
	}
	return sink.Close()
}

// Release is a no-op for in-memory snapshots.
func (s *snapshot) Release() {}

// snapshotRestore reads a snapshot from the given reader.
func snapshotRestore(r io.ReadCloser) (map[string]*store.Item, error) {
	defer r.Close()
	var data map[string]*store.Item
	if err := json.NewDecoder(r).Decode(&data); err != nil {
		return nil, err
	}
	return data, nil
}
