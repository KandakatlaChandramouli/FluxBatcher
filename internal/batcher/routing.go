package batcher

type RoutingStrategy uint32

const (
	RoutingHash RoutingStrategy = iota
	RoutingP2C
)
