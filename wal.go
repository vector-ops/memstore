package main

import (
	"bufio"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"time"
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
	Header   walHeader  `json:"header"`
	Payload  walPayload `json:"payload"`
	Checksum uint32     `json:"checksum"`
}

type walHeader struct {
	Len int `json:"len"`
}

type walPayload struct {
	K  string `json:"k"`
	V  []byte `json:"v"`
	OP int    `json:"op"`
}

func NewWAL(cfg string) (*WAL, error) {
	wcfg, err := loadConfig(cfg)
	if err != nil {
		return nil, err
	}

	f, err := lastFile(wcfg.LogDir)
	if err != nil {
		return nil, err
	}

	return &WAL{
		cfg: wcfg,
		f:   f,
	}, nil
}

func NewWALWithConfig(cfg walConfig) (*WAL, error) {
	f, err := lastFile(cfg.LogDir)
	if err != nil {
		return nil, err
	}

	return &WAL{
		cfg: cfg,
		f:   f,
	}, nil
}

func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.f.Close()
}

func (w *WAL) Replay() (map[string][]byte, error) {
	entries, err := os.ReadDir(w.cfg.LogDir)
	if err != nil {
		return nil, err
	}

	files := make([]string, 0)

	for _, e := range entries {
		if e.IsDir() {
			continue
		}

		files = append(files, e.Name())
	}

	slices.Sort(files)

	d := make(map[string][]byte)

	for _, fn := range files {
		fn = filepath.Join(w.cfg.LogDir, fn)
		f, err := os.Open(fn)
		if err != nil {
			return nil, err
		}

		rd := bufio.NewReader(f)
		var line []byte

		for {
			part, isPrefix, err := rd.ReadLine()
			if err != nil {
				if errors.Is(err, io.EOF) {
					break
				}
				f.Close()
				return nil, err
			}

			line = append(line, part...)
			if isPrefix {
				continue
			}

			var entry walEntry
			err = json.Unmarshal(line, &entry)
			if err != nil {
				if _, peekErr := rd.Peek(1); peekErr != nil {
					f.Close()
					return nil, fmt.Errorf("replay failed on corrupted record in file: %s", f.Name())
				}
				continue
			}

			if !validChecksum(entry.Checksum, entry.Payload) {
				f.Close()
				return nil, fmt.Errorf("invalid record in file: %s", f.Name())
			}

			keyRaw, err := base64.StdEncoding.DecodeString(entry.Payload.K)
			if err != nil {
				f.Close()
				return nil, err
			}

			key := string(keyRaw)

			switch entry.Payload.OP {
			case walAppend:
				d[key] = entry.Payload.V
			case walTombstone:
				delete(d, key)
			}
			line = line[:0]
		}

		f.Close()
	}

	return d, nil
}

func (w *WAL) Append(k string, v []byte, op int) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	k = base64.StdEncoding.EncodeToString([]byte(k))
	p := walPayload{K: k, V: v, OP: op}

	return w.flush(p)
}

func (w *WAL) flush(p walPayload) error {
	d, err := json.Marshal(p)
	if err != nil {
		return err
	}

	checksum := crc32.ChecksumIEEE(d)

	e := walEntry{Header: walHeader{Len: len(d)}, Payload: p, Checksum: checksum}

	d, err = json.Marshal(e)
	if err != nil {
		return err
	}

	d = append(d, '\n')

	info, err := w.f.Stat()
	if err != nil {
		return err
	}

	if info.Size() >= int64(w.cfg.MaxFileSizeKB*1024) {
		name := fmt.Sprintf("%s.jsonl", strconv.Itoa(int(time.Now().UnixNano())))
		name = filepath.Join(w.cfg.LogDir, name)
		f, err := openLogFile(name)
		if err != nil {
			return err
		}

		w.f.Close()
		w.f = f
	}

	n, err := w.f.Write(d)
	if err != nil {
		return err
	}

	if n != len(d) {
		return fmt.Errorf("failed to write all contents")
	}

	return w.Sync()
}

func (w *WAL) Sync() error {
	return w.f.Sync()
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

func lastFile(dir string) (*os.File, error) {

	err := os.MkdirAll(dir, os.ModePerm)
	if err != nil {
		return nil, err
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}

	files := make([]string, 0)

	for _, e := range entries {
		if e.IsDir() {
			continue
		}

		files = append(files, e.Name())
	}

	slices.Sort(files)

	var name string
	if len(files) > 0 {
		name = files[len(files)-1]
	} else {
		name = fmt.Sprintf("%s.jsonl", strconv.Itoa(int(time.Now().UnixNano())))
	}
	name = filepath.Join(dir, name)

	f, err := openLogFile(name)
	if err != nil {
		return nil, err
	}

	return f, nil
}

func openLogFile(name string) (*os.File, error) {
	f, err := os.OpenFile(name, os.O_CREATE|os.O_APPEND|os.O_WRONLY, os.ModePerm)
	if err != nil {
		return nil, err
	}

	return f, nil
}

func validChecksum(checksum uint32, payload walPayload) bool {
	raw, err := json.Marshal(payload)
	if err != nil {
		return false
	}

	actual := crc32.ChecksumIEEE(raw)

	return actual == checksum
}
