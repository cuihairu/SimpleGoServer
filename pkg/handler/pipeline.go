package handler

import "net"

type Pipeline interface {

	// AddFirst inserts handlers right after the head, keeping argument
	// order: AddFirst(a, b) yields head→a→b, the mirror image of AddLast.
	AddFirst(handlers ...Handler) Pipeline

	// AddLast add a handler to the last.
	AddLast(handlers ...Handler) Pipeline

	// AddHandler add handlers in position.
	AddHandler(position int, handlers ...Handler) Pipeline

	// IndexOf find fist index of handler.
	IndexOf(func(Handler) bool) int

	// LastIndexOf find last index of handler.
	LastIndexOf(func(Handler) bool) int

	// ContextAt get context by position.
	ContextAt(position int) Context

	// Size of handler
	Size() int

	Conn() net.Conn

	FireActive()
	FireRead(message Message)
	// FireWrite starts an outbound event at the tail; a panicking outbound
	// handler is converted into an exception event instead of escaping into
	// the caller's goroutine (mirrors Write).
	FireWrite(message Message)
	FireException(ex Exception)
	FireInactive(ex Exception)
}

type PipelineInitializer func(pipeline Pipeline) error
