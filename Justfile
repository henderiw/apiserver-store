postgres_image := "postgres:16"

# List the recipes
default:
    @just --list

# Everything CI runs. The Postgres tests are skipped unless TEST_POSTGRES_DSN is set
ci: tidy-check fmt-check build vet test

# Everything, including the Postgres tests (needs docker)
all: ci test-postgres

build:
    go build ./...

vet:
    go vet ./...

# Run the tests with the race detector, e.g. `just test ./pkg/generic/... -run TestDelete`
test *args="./...":
    go test -race {{ args }}

# Run the tests repeatedly to find flaky ones
test-repeat count="10":
    go test -race -count={{ count }} ./...

# Run the Postgres tests against a throwaway container
test-postgres:
    #!/usr/bin/env bash
    set -euo pipefail
    id=$(docker run -d --rm -e POSTGRES_PASSWORD=postgres -p 127.0.0.1::5432 {{ postgres_image }})
    trap 'docker stop "$id" >/dev/null' EXIT
    # Over TCP: during its initialization the server only listens on a unix socket.
    ready=false
    for _ in $(seq 60); do
        if docker exec "$id" pg_isready -q -h 127.0.0.1 -U postgres; then ready=true; break; fi
        sleep 0.5
    done
    $ready || { echo "postgres did not start" >&2; docker logs "$id" >&2; exit 1; }
    port=$(docker port "$id" 5432/tcp | head -n1 | sed 's/.*://')
    TEST_POSTGRES_DSN="host=127.0.0.1 port=$port user=postgres password=postgres dbname=postgres sslmode=disable" \
        go test -race -count=1 ./pkg/storebackend/postgres/...

# Write a coverage report to coverage.out and print the total
cover:
    go test -coverprofile=coverage.out ./...
    go tool cover -func=coverage.out | tail -n 1

# Format the code
fmt:
    gofmt -w pkg

# Fail if code is not formatted
fmt-check:
    #!/usr/bin/env bash
    set -euo pipefail
    files=$(gofmt -l pkg)
    if [ -n "$files" ]; then
        printf 'not formatted, run "just fmt":\n%s\n' "$files" >&2
        exit 1
    fi

# Update go.mod and go.sum
tidy:
    go mod tidy

# Fail if go.mod or go.sum is not tidy
tidy-check:
    go mod tidy -diff
