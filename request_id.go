package discover

import (
	"sync/atomic"

	"github.com/api-go/id"
)

var requestIDMaker atomic.Pointer[id.IDMaker]

// SetRequestIDMaker shares the ID maker configured by Service with Discover.
func SetRequestIDMaker(maker *id.IDMaker) {
	requestIDMaker.Store(maker)
}

func newRequestID() string {
	maker := requestIDMaker.Load()
	if maker == nil {
		maker = id.DefaultIDMaker
	}
	return maker.Get12BytesUltraPerSecond()
}
