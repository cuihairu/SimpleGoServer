package handler

import (
	"bytes"
	"fmt"
	"github.com/cuihairu/simplegoserver/pkg/utils"
	"io"
	"sync"
)

var (
	onceHeadHandler     sync.Once
	instanceHeadHandler *HeadHandler
)

type HeadHandler struct {
}

func NewHeadHandler() *HeadHandler {
	onceHeadHandler.Do(func() {
		instanceHeadHandler = &HeadHandler{}
	})
	return instanceHeadHandler
}

type Buffer interface {
	Bytes() []byte
}

func (h HeadHandler) HandleWrite(ctx OutboundContext, message Message) {
	switch m := message.(type) {
	case []byte:
		_, err := ctx.Conn().Write(m)
		utils.AssertWrite(err)
	case [][]byte:
		var buffer bytes.Buffer
		for _, b := range m {
			_, err := buffer.Write(b)
			utils.AssertWrite(err)
		}
		_, err := ctx.Conn().Write(buffer.Bytes())
		utils.AssertWrite(err)
	case Buffer:
		_, err := ctx.Conn().Write(m.Bytes())
		utils.AssertWrite(err)
	case io.WriterTo:
		_, err := m.WriteTo(ctx.Conn())
		utils.AssertWrite(err)
	case io.Reader:
		_, err := io.Copy(ctx.Conn(), m)
		utils.AssertWrite(err)
	default:
		panic(fmt.Errorf("unsupported type: %T", m))
	}
}

var _ OutboundHandler = (*HeadHandler)(nil)
