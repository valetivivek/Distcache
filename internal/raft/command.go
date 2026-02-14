package raft

import (
	"encoding/json"
	"fmt"
)

// CommandType identifies the operation.
type CommandType string

const (
	CmdSet    CommandType = "set"
	CmdDelete CommandType = "delete"
	CmdBatch  CommandType = "batch"
)

// Command is the payload for Raft log entries.
type Command struct {
	Type  CommandType    `json:"type"`
	Key   string        `json:"key,omitempty"`
	Value []byte        `json:"value,omitempty"`
	TTL   int64         `json:"ttl,omitempty"`
	Items []BatchItem   `json:"items,omitempty"`
}

type BatchItem struct {
	Key   string `json:"key"`
	Value []byte `json:"value"`
	TTL   int64  `json:"ttl"`
}

// Encode serializes a command to bytes.
func Encode(cmd *Command) ([]byte, error) {
	return json.Marshal(cmd)
}

// Decode deserializes a command from bytes.
func Decode(data []byte) (*Command, error) {
	var cmd Command
	if err := json.Unmarshal(data, &cmd); err != nil {
		return nil, err
	}
	return &cmd, nil
}

// NewSetCommand creates a Set command.
func NewSetCommand(key string, value []byte, ttl int64) *Command {
	return &Command{Type: CmdSet, Key: key, Value: value, TTL: ttl}
}

// NewDeleteCommand creates a Delete command.
func NewDeleteCommand(key string) *Command {
	return &Command{Type: CmdDelete, Key: key}
}

// NewBatchCommand creates a BatchSet command.
func NewBatchCommand(items []BatchItem) *Command {
	return &Command{Type: CmdBatch, Items: items}
}

// Validate ensures the command is well-formed.
func (c *Command) Validate() error {
	switch c.Type {
	case CmdSet:
		if c.Key == "" {
			return fmt.Errorf("set requires key")
		}
	case CmdDelete:
		if c.Key == "" {
			return fmt.Errorf("delete requires key")
		}
	case CmdBatch:
		if len(c.Items) == 0 {
			return fmt.Errorf("batch requires at least one item")
		}
	default:
		return fmt.Errorf("unknown command type: %s", c.Type)
	}
	return nil
}
