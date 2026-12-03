package handler

import (
	"github.com/cuihairu/simplegoserver/pkg/event"
	"log"
	"net"
	"os"
	"sync"
)

var (
	onceErrorHandler     sync.Once
	instanceErrorHandler *ErrorHandler
)

type ErrorHandler struct {
	logger    *log.Logger
	errLogger *log.Logger
}

func (e ErrorHandler) OnStartup() {
	e.logger.Printf("server is starting up")
}

func (e ErrorHandler) OnReload() {
	e.logger.Printf("server is reloading")
}

func (e ErrorHandler) OnShutdown() {
	e.logger.Printf("server is shutting down")
}

func (e ErrorHandler) OnError(err any) {
	e.errLogger.Println(err)
}

func (e ErrorHandler) OnConnect(conn net.Conn) {
	e.logger.Printf("new connect :%s", conn.RemoteAddr())
}

func (e ErrorHandler) HandleException(ctx ExceptionContext, ex Exception) {
	e.errLogger.Printf("handle exception :%s", ex)
	// mirror the tail sentinel: this handler is the default pipeline's
	// first ExceptionHandler, so the tail never sees the event — logging
	// alone would leave the connection wedged open (every write failing,
	// nothing reaping it) instead of ending it like TailHeader does
	_ = ctx.Conn().Close()
}

func NewErrorHandler() *ErrorHandler {
	onceErrorHandler.Do(func() {
		instanceErrorHandler = &ErrorHandler{
			errLogger: log.New(os.Stderr, "[Error]", log.LstdFlags),
			logger:    log.New(os.Stdout, "[Info]", log.LstdFlags),
		}
	})
	return instanceErrorHandler
}

var _ ExceptionHandler = (*ErrorHandler)(nil)
var _ event.Listener = (*ErrorHandler)(nil)
