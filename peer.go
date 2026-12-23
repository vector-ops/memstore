package main

import (
	"fmt"
	"io"
	"log/slog"
	"net"

	"github.com/tidwall/resp"
)

type Peer struct {
	conn  net.Conn
	msgCh chan Message
	delCh chan *Peer
}

func (p *Peer) Send(res Response) (int, error) {
	return p.conn.Write(res.Serialize())
}

func NewPeer(conn net.Conn, msgCh chan Message, delCh chan *Peer) *Peer {
	return &Peer{
		conn:  conn,
		msgCh: msgCh,
		delCh: delCh,
	}
}

func (p *Peer) readLoop() error {

	rd := resp.NewReader(p.conn)
	for {
		v, _, err := rd.ReadValue()
		if err == io.EOF {
			p.delCh <- p
			break
		}
		if err != nil {
			return err
		}

		if v.Type() == resp.Array {
			vals := v.Array()
			if len(vals) < 1 {
				_, err := p.Send(ErrorResponse{kind: "ERR", message: fmt.Sprintf("invalid command: '%s'", v.String())})
				if err != nil {
					slog.Error("peer send error", "err", err)
				}
				continue
			}

			c := vals[0]
			switch c.String() {
			case CommandGET:
				if len(vals) != 2 {
					_, err := p.Send(ErrorResponse{kind: "ERR", message: "invalid number of variables for GET command"})
					if err != nil {
						slog.Error("peer send error", "err", err)
					}
					continue
				}
				cmd := GetCommand{
					key: vals[1].Bytes(),
				}
				p.msgCh <- Message{
					cmd:  cmd,
					peer: p,
				}
			case CommandSET:
				if len(vals) != 3 {
					_, err := p.Send(ErrorResponse{kind: "ERR", message: "invalid number of variables for SET command"})
					if err != nil {
						slog.Error("peer send error", "err", err)
					}
					continue
				}
				cmd := SetCommand{
					key:   vals[1].Bytes(),
					value: vals[2].Bytes(),
				}
				p.msgCh <- Message{
					cmd:  cmd,
					peer: p,
				}
			case CommandDEL:
				if len(vals) != 2 {
					_, err := p.Send(ErrorResponse{kind: "ERR", message: "invalid number of variables for DEL command"})
					if err != nil {
						slog.Error("peer send error", "err", err)
					}
					continue
				}
				cmd := DelCommand{
					key: vals[1].Bytes(),
				}
				p.msgCh <- Message{
					cmd:  cmd,
					peer: p,
				}
			default:
				_, err := p.Send(ErrorResponse{kind: "ERR", message: fmt.Sprintf("invalid command: '%s'", v.String())})
				if err != nil {
					slog.Error("peer send error", "err", err)
				}
				continue
			}

		}
	}
	return nil
}
