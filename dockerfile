FROM docker.io/library/golang:1.27 AS build
WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /bin/ietf-server ./cmd/server \
 && CGO_ENABLED=0 go build -o /bin/ietf-migrate ./cmd/migrate \
 && CGO_ENABLED=0 go build -o /bin/ietf-pipeline ./cmd/pipeline

FROM docker.io/library/alpine:latest
RUN apk add --no-cache ca-certificates
WORKDIR /app
COPY --from=build /bin/ietf-* /bin/
COPY --from=build /app/data /app/data
COPY .env /app/.env
EXPOSE 3030
CMD ["/bin/ietf-server"]
