# syntax=docker/dockerfile:1

FROM golang:1.24-alpine AS builder
WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags "-s -w" -o /out/lanparty-server ./cmd/server

FROM alpine:3.20
RUN apk add --no-cache ca-certificates tzdata && \
    adduser -D -u 10001 lanparty

COPY --from=builder /out/lanparty-server /usr/local/bin/lanparty-server

USER lanparty
EXPOSE 8080/tcp 3478/udp 3479/udp

ENTRYPOINT ["/usr/local/bin/lanparty-server"]
CMD ["-http", "127.0.0.1:8080", "-udp", ":3478"]
