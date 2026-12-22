package main

import (
	"fmt"
	"io"
	"net"

	"github.com/tidwall/resp"
)

type Peer struct {
	conn  net.Conn
	msgCh chan Message
	delCh chan *Peer
}

func (p *Peer) Send(msg []byte) (int, error) {
	return p.conn.Write(msg)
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
				return fmt.Errorf("invalid command")
			}

			c := vals[0]
			switch c.String() {
			case CommandGET:
				if len(vals) != 2 {
					return fmt.Errorf("invalid number of variables for GET command")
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
					return fmt.Errorf("invalid number of variables for SET command")
				}
				cmd := SetCommand{
					key:   vals[1].Bytes(),
					value: vals[2].Bytes(),
				}
				p.msgCh <- Message{
					cmd:  cmd,
					peer: p,
				}
			default:
				return fmt.Errorf("unsupported command")
			}

		}
	}
	return nil
}
