package main

import (
	"flag"
	"fmt"
	"log"
	"log/slog"
	"net"
)

const DefaultListenAddr = ":3000"

type Config struct {
	ListenAddr string
}

type Message struct {
	cmd  Command
	peer *Peer
}

type Server struct {
	Config
	peers     map[*Peer]bool
	ln        net.Listener
	addPeerCh chan *Peer
	delPeerCh chan *Peer
	quitCh    chan struct{}
	msgCh     chan Message

	kv *KV
}

func NewServer(cfg Config) *Server {
	if len(cfg.ListenAddr) == 0 {
		cfg.ListenAddr = DefaultListenAddr
	}

	return &Server{
		Config:    cfg,
		peers:     make(map[*Peer]bool),
		addPeerCh: make(chan *Peer),
		delPeerCh: make(chan *Peer),
		quitCh:    make(chan struct{}),
		msgCh:     make(chan Message),
		kv:        NewKeyVal(),
	}
}

func (s *Server) Start() error {
	ln, err := net.Listen("tcp", s.ListenAddr)
	if err != nil {
		return err
	}
	s.ln = ln

	go s.loop()

	slog.Info("memstore server running", "listenAddr", s.ListenAddr)

	return s.acceptLoop()

}

func (s *Server) handleMsg(msg Message) ([]byte, error) {

	switch v := msg.cmd.(type) {
	case SetCommand:
		err := s.kv.Set(v.key, v.value)
		if err != nil {
			return nil, err
		}
		return v.value, nil
	case GetCommand:
		val, ok := s.kv.Get(v.key)
		if !ok {
			return nil, fmt.Errorf("key not found")
		}
		return val, nil
	case DelCommand:
		err := s.kv.Drop(v.key)
		if err != nil {
			return nil, err
		}
	}
	return []byte("success"), nil
}

func (s *Server) loop() {
	for {
		select {
		case msg := <-s.msgCh:
			resp, err := s.handleMsg(msg)
			if err != nil {
				slog.Error("raw message error", "err", err)
				resp = []byte(err.Error())
			}
			_, err = msg.peer.Send(resp)
			if err != nil {
				slog.Error("peer send error", "err", err)
			}

		case <-s.quitCh:
			return
		case peer := <-s.addPeerCh:
			slog.Info("new peer connected", "remoteAddr", peer.conn.RemoteAddr())
			s.peers[peer] = true

		case peer := <-s.delPeerCh:
			slog.Info("peer disconnected", "remoteAddr", peer.conn.RemoteAddr())
			delete(s.peers, peer)
		}
	}
}

func (s *Server) acceptLoop() error {
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			slog.Error("accept error: ", "err", err)
			continue
		}

		go s.handleConn(conn)
	}
}

func (s *Server) handleConn(conn net.Conn) {
	peer := NewPeer(conn, s.msgCh, s.delPeerCh)
	s.addPeerCh <- peer
	if err := peer.readLoop(); err != nil {
		slog.Error("peer read error", "err", err, "remoteAddr", conn.RemoteAddr())
	}
}

func main() {
	var listenAddr string
	flag.StringVar(&listenAddr, "listenAddr", DefaultListenAddr, "Specify the listen address for the goredis server or use default (3000)")
	flag.Parse()
	server := NewServer(Config{
		ListenAddr: listenAddr,
	})

	log.Fatal(server.Start())

}
