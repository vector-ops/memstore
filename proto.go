package main

import (
	"fmt"
	"strings"
)

const (
	CommandSET = "SET"
	CommandGET = "GET"
	CommandDEL = "DEL"
)

type Command any

type SetCommand struct {
	key, value []byte
}
type GetCommand struct {
	key []byte
}
type DelCommand struct {
	key []byte
}

type Response interface {
	Serialize() []byte
	String() string
}

type OKResponse struct {
}

func (OKResponse) Serialize() []byte {
	return []byte("+OK\r\n")
}
func (OKResponse) String() string {
	return "OK"
}

type ValResponse struct {
	value []byte
}

func (r ValResponse) Serialize() []byte {
	// supports on string values
	return fmt.Appendf(nil, "+%s\r\n", string(r.value))
}

func (r ValResponse) String() string {
	return string(r.value)
}

type ErrorResponse struct {
	kind    string
	message string
}

func (r ErrorResponse) Serialize() []byte {
	msg := fmt.Sprintf("-%s %s\r\n", strings.ToUpper(r.kind), r.message)
	return []byte(msg)
}
func (r ErrorResponse) String() string {
	return r.message
}
