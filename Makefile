BINARY := bin/database-kit

.PHONY: build test lint fmt

build:
	go build -o $(BINARY) ./cmd/database-kit

test:
	go test ./...

lint:
	go vet ./...

fmt:
	gofmt -w .
