.PHONY: build test run-server lab-up chaos clean

build:
	go build -o bin/opspi-server ./cmd/server
	go build -o bin/opspi-lab ./lab/services/cmd/labd
	go build -o bin/opspi-chaos ./lab/chaos

test:
	go test -v ./...

run-server:
	go run ./cmd/server

lab-up:
	go run ./lab/services/cmd/labd

FAULT ?= slow_sql
chaos:
	go run ./lab/chaos -fault $(FAULT)

clean:
	rm -rf bin/
