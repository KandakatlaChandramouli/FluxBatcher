#!/usr/bin/env bash

go tool pprof \
  -http=:8082 \
  http://localhost:6060/debug/pprof/profile?seconds=20
