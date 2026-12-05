FROM golang:1.22-alpine AS build
WORKDIR /src
COPY go.mod ./
COPY . .
RUN CGO_ENABLED=0 go build -o /out/server ./cmd/server \
 && CGO_ENABLED=0 go build -o /out/loadtest ./cmd/loadtest

FROM alpine:3.20
RUN adduser -D -u 10001 app
COPY --from=build /out/server /out/loadtest /usr/local/bin/
USER app
EXPOSE 8080
ENTRYPOINT ["server"]
