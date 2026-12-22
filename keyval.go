package main

import (
	"log"
	"sync"
)

type KV struct {
	mu   sync.RWMutex
	data map[string][]byte
	wal  *WAL
}

func NewKeyVal() *KV {

	wal, err := NewWALWithConfig(walConfig{MaxFileSizeKB: 300, LogDir: "log"})
	if err != nil {
		log.Fatalf("failed to initialise write ahead log: %v", err)
	}

	d, err := wal.Replay()
	if err != nil {
		wal.Close()
		log.Fatalf("failed to load data from write ahead log: %v", err)
	}

	return &KV{
		data: d,
		wal:  wal,
	}
}

func (kv *KV) Set(key, value []byte) error {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	kv.data[string(key)] = value
	return kv.wal.Append(string(key), value, walAppend)
}

func (kv *KV) Get(key []byte) ([]byte, bool) {
	kv.mu.RLock()
	defer kv.mu.RUnlock()
	val, ok := kv.data[string(key)]
	return val, ok
}

func (kv *KV) Drop(key []byte) error {
	kv.mu.RLock()
	defer kv.mu.RUnlock()
	delete(kv.data, string(key))
	return kv.wal.Append(string(key), nil, walTombstone)
}
