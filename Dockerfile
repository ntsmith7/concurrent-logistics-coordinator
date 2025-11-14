# syntax=docker/dockerfile:1
FROM golang:1.23-alpine
WORKDIR /app

# Copy go.mod first for better caching
COPY go.mod .
RUN go mod download

# Copy all source files
COPY . .

# Build the binary
RUN go build -o challenge .

ENTRYPOINT ["/app/challenge"]