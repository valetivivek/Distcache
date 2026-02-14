package raft

import (
	"io"
	"log/slog"

	"github.com/distcache/distcache/internal/store"
	hashicorpraft "github.com/hashicorp/raft"
)

// FSM implements hashicorp/raft.FSM for the key-value store.
type FSM struct {
	store *store.Store
	log   *slog.Logger
}

// NewFSM creates a new FSM backed by the given store.
func NewFSM(s *store.Store, logger *slog.Logger) *FSM {
	if logger == nil {
		logger = slog.Default()
	}
	return &FSM{store: s, log: logger}
}

// Apply applies a Raft log entry to the store.
// This is the critical path for consistency: applied in log order on all nodes.
func (f *FSM) Apply(log *hashicorpraft.Log) interface{} {
	cmd, err := Decode(log.Data)
	if err != nil {
		f.log.Error("fsm apply decode error", "err", err)
		return err
	}
	if err := cmd.Validate(); err != nil {
		f.log.Error("fsm apply validate error", "err", err)
		return err
	}

	switch cmd.Type {
	case CmdSet:
		f.store.Set(cmd.Key, cmd.Value, cmd.TTL)
	case CmdDelete:
		f.store.Delete(cmd.Key)
	case CmdBatch:
		for _, it := range cmd.Items {
			f.store.Set(it.Key, it.Value, it.TTL)
		}
	}
	return nil
}

// Snapshot returns a snapshot of the current store state.
func (f *FSM) Snapshot() (hashicorpraft.FSMSnapshot, error) {
	return newSnapshot(f.store.GetForSnapshot())
}

// Restore restores the store from a snapshot.
func (f *FSM) Restore(r io.ReadCloser) error {
	data, err := snapshotRestore(r)
	if err != nil {
		return err
	}
	f.store.RestoreFromSnapshot(data)
	return nil
}
