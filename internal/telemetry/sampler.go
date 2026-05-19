package telemetry

import "sync/atomic"

type Sampler struct {
	counter atomic.Uint64
	rate    uint64
}

func NewSampler(
	rate uint64,
) *Sampler {

	return &Sampler{
		rate: rate,
	}
}

func (s *Sampler) Allow() bool {

	v := s.counter.Add(1)

	return v%s.rate == 0
}
