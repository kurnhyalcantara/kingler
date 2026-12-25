.PHONY: test lint tidy

test:
	go test -race -cover ./...

lint:
	golangci-lint run ./...

tidy:
	go mod tidy
