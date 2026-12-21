.PHONY: build test run-server lab-up chaos eval clean

build:
	go build -o bin/opspi-server ./cmd/server
	go build -o bin/opspi-lab ./lab/services/cmd/labd
	go build -o bin/opspi-chaos ./lab/chaos
	go build -o bin/opspi-eval ./cmd/eval

test:
	go test -v ./...

run-server:
	go run ./cmd/server

lab-up:
	go run ./lab/services/cmd/labd

FAULT ?= slow_sql
chaos:
	go run ./lab/chaos -fault $(FAULT)

EVAL_MODE ?= ab
EVAL_SIDECAR_MODE ?= pi-scripted
eval:
	go run ./cmd/eval -mode $(EVAL_MODE) -sidecar-mode $(EVAL_SIDECAR_MODE)

clean:
	rm -rf bin/
