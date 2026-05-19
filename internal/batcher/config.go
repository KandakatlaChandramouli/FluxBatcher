package batcher

import "time"

type Config struct {
	BatchSize      int
	FlushTimeout   time.Duration
	InferenceDelay time.Duration
}

func DefaultConfig() Config {
	return Config{
		BatchSize:      32,
		FlushTimeout:   4 * time.Millisecond,
		InferenceDelay: 15 * time.Millisecond,
	}
}
