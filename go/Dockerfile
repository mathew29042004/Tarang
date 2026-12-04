# Builds tarang-sim, tarang-bridge, tarang-api and the web UI. Build context: repo root.
FROM node:22-alpine AS ui
WORKDIR /ui
COPY ui/package.json ui/package-lock.json* ./
RUN npm install --no-audit --no-fund
COPY ui ./
RUN npm run build

FROM golang:alpine AS build
RUN apk add --no-cache protobuf protobuf-dev && \
    go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.10
WORKDIR /src
COPY go/go.mod go/go.sum ./go/
RUN cd go && go mod download
COPY schemas ./schemas
COPY go ./go
RUN protoc -I schemas --go_out=go --go_opt=module=github.com/mathew29042004/tarang/go \
      schemas/tarang/telemetry/v1/telemetry.proto && \
    cd go && go vet ./... && go test ./... && CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/ ./cmd/...

FROM alpine:3
RUN apk add --no-cache ca-certificates tzdata
COPY --from=build /out/ /usr/local/bin/
COPY --from=ui /ui/dist /srv/ui
