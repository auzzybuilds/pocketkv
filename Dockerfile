FROM golang:1.23-alpine AS build

WORKDIR /src
COPY go.mod ./
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -o /out/pocketkv ./cmd/pocketkv \
    && CGO_ENABLED=0 go build -trimpath -o /out/pocketkv-bench ./cmd/bench

FROM alpine:3.20

RUN addgroup -S pocketkv && adduser -S -G pocketkv pocketkv \
    && mkdir -p /data && chown pocketkv:pocketkv /data
COPY --from=build /out/pocketkv /usr/local/bin/pocketkv
COPY --from=build /out/pocketkv-bench /usr/local/bin/pocketkv-bench

USER pocketkv
EXPOSE 6380
VOLUME ["/data"]

ENTRYPOINT ["pocketkv"]
CMD ["-addr", "0.0.0.0:6380", "-data-dir", "/data", "-appendonly=true", "-appendfsync", "everysec"]
