# syntax=docker/dockerfile:1
FROM --platform=$BUILDPLATFORM golang:1.25-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG TARGETOS TARGETARCH
ARG VERSION=dev COMMIT=unknown DATE=unknown
RUN P=github.com/JayabrataBasu/VeridicalDB/internal/build && \
    CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath \
      -ldflags "-s -w -X $P.Version=$VERSION -X $P.Commit=$COMMIT -X $P.Date=$DATE" \
      -o /out/veridicaldb ./cmd/veridicaldb
RUN mkdir -m 700 /out/data

FROM scratch
COPY --from=build /out/veridicaldb /veridicaldb
# Not root. A directory of the host that is mounted here must belong to 65532.
COPY --from=build --chown=65532:65532 /out/data /data
USER 65532:65532
VOLUME /data
# server.host defaults to 127.0.0.1, which is unreachable from outside a container.
ENV VERIDICAL_SERVER_HOST=0.0.0.0 VERIDICAL_STORAGE_DATA_DIR=/data
# 8081 serves /health and /metrics, and /debug/pprof: do not publish it openly.
EXPOSE 5432 8081
ENTRYPOINT ["/veridicaldb"]
CMD ["--serve", "--init"]
