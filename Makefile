build:
	@go build -o bin/4at

run: build
	@./bin/4at

test:
	@go test ./... -v
