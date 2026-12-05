package main

const (
	CommandSET = "SET"
	CommandGET = "GET"
)

type Command any

type SetCommand struct {
	key, value []byte
}
type GetCommand struct {
	key []byte
}
