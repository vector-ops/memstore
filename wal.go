package main

import (
	"encoding/json"
	"fmt"
	"os"
	"sync"
)

const (
	walAppend = iota
	walTombstone
)

type WAL struct {
	mu  sync.RWMutex
	f   *os.File
	cfg walConfig
}

type walConfig struct {
	MaxFileSizeKB int    `json:"maxFileSizeKB"`
	LogDir        string `json:"logDir"`
}

type walEntry struct {
	K  string `json:"k"`
	V  []byte `json:"v"`
	OP int    `json:"op"`
}

func NewWAL(cfg string) (*WAL, error) {
	wcfg, err := loadConfig(cfg)
	if err != nil {
		return nil, err
	}
	return &WAL{
		cfg: wcfg,
	}, nil
}

func NewWALWithConfig(cfg walConfig) (*WAL, error) {
	return &WAL{
		cfg: cfg,
	}, nil
}

func (w *WAL) Append(k string, v []byte) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	e := walEntry{K: k, V: v, OP: walAppend}

	return w.flush(e)
}

func (w *WAL) flush(entry walEntry) error {
	d, err := json.Marshal(entry)
	if err != nil {
		return err
	}

	n, err := w.f.Write(d)
	if err != nil {
		return err
	}

	if n != len(d) {
		return fmt.Errorf("failed to write all contents")
	}

	return nil
}

func loadConfig(p string) (walConfig, error) {
	raw, err := os.ReadFile(p)
	if err != nil {
		return walConfig{}, err
	}

	var cfg walConfig
	err = json.Unmarshal(raw, &cfg)
	if err != nil {
		return walConfig{}, err
	}

	return cfg, nil
}
