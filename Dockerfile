# Build on the runner's own platform and cross-compile (pure Go, no cgo),
# so multi-arch images don't run the Go toolchain under emulation.
FROM --platform=$BUILDPLATFORM golang:1.25-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG VERSION=0.1.0
ARG TARGETOS
ARG TARGETARCH
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -trimpath -ldflags "-s -w -X main.version=${VERSION}" -o /trig ./cmd/trig

FROM alpine:3.20
RUN apk add --no-cache ca-certificates tzdata && adduser -D -u 10001 trig
USER trig
WORKDIR /data
COPY --from=build /trig /usr/local/bin/trig
ENV TRIG_ADDR=:8791 TRIG_DATABASE_URL=/data/trig.db
EXPOSE 8791
ENTRYPOINT ["trig"]
CMD ["serve"]
