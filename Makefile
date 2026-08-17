.PHONY: test run tidy

tidy:
	go mod tidy

test:
	go test ./... -count=1

run:
	go run ./cmd/server
