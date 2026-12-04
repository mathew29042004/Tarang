# tarang-chargers: public EV charger ingestion. Needs osmium (Debian package) to read the
# Geofabrik OpenStreetMap extract. Build context: repo root.
FROM golang:alpine AS build
WORKDIR /src/go
COPY go/go.mod go/go.sum ./
RUN go mod download
COPY go ./
RUN go vet ./cmd/tarang-chargers && go test ./cmd/tarang-chargers && \
    CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/tarang-chargers ./cmd/tarang-chargers

FROM debian:stable-slim
RUN apt-get update && apt-get install -y --no-install-recommends osmium-tool ca-certificates tzdata && \
    rm -rf /var/lib/apt/lists/*
COPY --from=build /out/tarang-chargers /usr/local/bin/tarang-chargers
ENTRYPOINT ["tarang-chargers"]
