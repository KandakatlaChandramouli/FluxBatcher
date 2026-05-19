package batcher

type Item struct {
	RequestID uint64
	ModelID   uint32
	SessionID uint32
	Priority  uint8

	Tokens []uint32

	EnqueuedAtUnixNano int64

	Done Completion
}
