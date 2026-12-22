package main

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
