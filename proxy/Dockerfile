# Base images are pinned by digest (the multi-platform index). To move to a
# newer patch release, replace the digest with the one
# `docker buildx imagetools inspect <tag>` prints.
FROM golang:1.22-alpine@sha256:1699c10032ca2582ec89a24a1312d986a3f094aed3d5c1147b19880afe40e052 AS builder
WORKDIR /app
COPY go.mod .
COPY main.go .
RUN CGO_ENABLED=0 GOOS=linux go build -o proxy .

FROM alpine:3.19@sha256:6baf43584bcb78f2e5847d1de515f23499913ac9f12bdf834811a3145eb11ca1
RUN apk add --no-cache ca-certificates \
    && addgroup -S -g 10001 proxy \
    && adduser -S -D -H -u 10001 -G proxy -h /nonexistent -s /sbin/nologin proxy
COPY --from=builder /app/proxy /usr/local/bin/proxy
# Unprivileged: the proxy listens on 8080 and writes nothing to disk.
USER 10001:10001
EXPOSE 8080
CMD ["proxy"]
