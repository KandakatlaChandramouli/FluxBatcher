build:
	go build ./...

run:
	go run ./cmd/runtime

bench:
	bash benchmarks/run.sh

profile:
	go tool pprof http://localhost:6060/debug/pprof/profile?seconds=20

fmt:
	find . -name '*.go' -exec gofmt -w {} +

clean:
	go clean -cache
	go clean -modcache
