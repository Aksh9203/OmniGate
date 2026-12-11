# syntax=docker/dockerfile:1

FROM golang:1.24-alpine AS builder
WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY cmd/ ./cmd/
COPY internal/ ./internal/
COPY configs/ ./configs/

RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/omnigate ./cmd/omnigate && \
    CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/mock-upstream ./cmd/mock-upstream

# Chaos Mock Upstream stage (~8MB static image)
FROM gcr.io/distroless/static-debian12:nonroot AS mock-upstream
COPY --from=builder /out/mock-upstream /usr/local/bin/mock-upstream
EXPOSE 9000
USER nonroot:nonroot
ENTRYPOINT ["/usr/local/bin/mock-upstream"]
CMD ["-addr", ":9000", "-ttft_ms", "10", "-token_delay_ms", "2", "-tokens_per_response", "8"]

# Default final stage: OmniGate Gateway (<20MB static distroless image with TLS roots)
FROM gcr.io/distroless/static-debian12:nonroot AS omnigate
COPY --from=builder /out/omnigate /usr/local/bin/omnigate
COPY --from=builder /src/configs/gateway.yaml /etc/omnigate/gateway.yaml
EXPOSE 8080
USER nonroot:nonroot
ENTRYPOINT ["/usr/local/bin/omnigate"]
CMD ["-config", "/etc/omnigate/gateway.yaml"]
