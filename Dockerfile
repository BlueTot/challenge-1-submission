# ------------ 1) BUILD STAGE ------------
FROM golang:1.22-bullseye AS build

# Let Go auto-download the required 1.25.4 toolchain based on go.mod
ENV GOTOOLCHAIN=auto
# Install Go-installed binaries into /usr/local/bin (on PATH)
ENV GOBIN=/usr/local/bin

# Install build-time dependencies:
# - protobuf-compiler: protoc
# - librdkafka-dev: for Confluent Kafka Go client (if you're using it)
# - ca-certificates: useful if you ever do TLS
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
      protobuf-compiler \
      librdkafka-dev \
      ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# Install protoc plugins for Go (what you did locally)
RUN go install google.golang.org/protobuf/cmd/protoc-gen-go@latest && \
    go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest

WORKDIR /app

# Optional but good for caching if you use Go modules
# If you don't have go.mod/go.sum, delete these two lines.
COPY go.mod go.sum ./ 
RUN go mod download || true

# Copy the rest of your source code
COPY . .

# Run your build script, which should create ./bin/appname
RUN chmod +x ./build.sh && ./build.sh


# ------------ 2) RUNTIME STAGE ------------
FROM debian:bullseye-slim

# Runtime dependency for librdkafka (if binary is dynamically linked)
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
      librdkafka1 \
      ca-certificates \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Copy the compiled binary from the build stage
# CHANGE "appname" to whatever your actual binary is called in ./bin/
COPY --from=build /app/bin/appname /app/appname

# Default entrypoint; in k8s you'll pass flags like --ticker, --broker, etc.
ENTRYPOINT ["/app/appname"]

