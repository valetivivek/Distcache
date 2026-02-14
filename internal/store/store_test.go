package store

import (
	"testing"
	"time"
)

func TestStore_SetGet(t *testing.T) {
	s := New()
	s.Set("k1", []byte("v1"), 0)
	v, ok, ttl := s.Get("k1")
	if !ok || string(v) != "v1" || ttl != 0 {
		t.Fatalf("Get k1: got value=%q ok=%v ttl=%d", v, ok, ttl)
	}
}

func TestStore_Delete(t *testing.T) {
	s := New()
	s.Set("k1", []byte("v1"), 0)
	s.Delete("k1")
	_, ok, _ := s.Get("k1")
	if ok {
		t.Fatal("expected k1 to be deleted")
	}
}

func TestStore_TTL(t *testing.T) {
	s := New()
	s.Set("k1", []byte("v1"), 10) // 10 seconds
	_, ok, ttl := s.Get("k1")
	if !ok {
		t.Fatal("expected k1 to exist")
	}
	if ttl <= 0 {
		t.Fatalf("expected ttl > 0, got %d", ttl)
	}
	s.Set("k2", []byte("v2"), 1) // 1 second
	time.Sleep(1100 * time.Millisecond)
	_, ok, _ = s.Get("k2")
	if ok {
		t.Fatal("expected k2 to be expired")
	}
}

func TestStore_SnapshotRestore(t *testing.T) {
	s := New()
	s.Set("a", []byte("1"), 0)
	s.Set("b", []byte("2"), 60)

	s2 := New()
	s2.RestoreFromSnapshot(s.GetForSnapshot())

	v, ok, _ := s2.Get("a")
	if !ok || string(v) != "1" {
		t.Fatalf("restore a: got %q ok=%v", v, ok)
	}
	v, ok, _ = s2.Get("b")
	if !ok || string(v) != "2" {
		t.Fatalf("restore b: got %q ok=%v", v, ok)
	}
}
