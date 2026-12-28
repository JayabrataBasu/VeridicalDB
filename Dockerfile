FROM golang:1.23-alpine AS build
WORKDIR /src
COPY . .
RUN apk add --no-cache git
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -ldflags "-s -w" -o /out/veridicaldb ./cmd/veridicaldb

FROM scratch
COPY --from=build /out/veridicaldb /veridicaldb
# server.host defaults to 127.0.0.1, which is unreachable from outside a container.
ENV VERIDICAL_SERVER_HOST=0.0.0.0
EXPOSE 5432
ENTRYPOINT ["/veridicaldb"]
