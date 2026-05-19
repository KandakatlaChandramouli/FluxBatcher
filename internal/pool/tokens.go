package pool

import "sync"

var TokenPool = sync.Pool{
	New: func() any {
		buf := make([]uint32, 0, 128)
		return &buf
	},
}

func AcquireTokens() *[]uint32 {
	return TokenPool.Get().(*[]uint32)
}

func ReleaseTokens(buf *[]uint32) {
	*buf = (*buf)[:0]
	TokenPool.Put(buf)
}
