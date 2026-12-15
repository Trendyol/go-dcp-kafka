# Build from repository root: docker build -f test/integration/Dockerfile .
FROM golang:1.27.4-alpine@sha256:70bd7ddea8b6cbe5d6943cde279d6b67feb10cc924fb9100d1d8757c1575b280 AS builder

WORKDIR /project

COPY . .

WORKDIR /project/test/integration

RUN go mod download && go mod verify
RUN CGO_ENABLED=0 go test -c -o /integration.test .

FROM alpine:3.25@sha256:69447917796609cfd4bc55d0e4989e311549510ca3c5ee4eb768e25dce5f78bc

WORKDIR /app

RUN apk --no-cache add ca-certificates

COPY --from=builder --chmod=0555 /integration.test ./integration.test
COPY --from=builder --chmod=0444 /project/test/integration/config.yml ./config.yml

USER 65532:65532

ENTRYPOINT ["./integration.test", "-test.v"]
