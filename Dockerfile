FROM golang:1.27-alpine AS builder

WORKDIR /app

COPY go.mod ./
RUN go mod download

COPY . .

RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o /app/bank-server ./cmd/bank-server

FROM alpine:latest

WORKDIR /app

RUN adduser -D -H appuser

COPY --from=builder /app/bank-server ./bank-server
RUN touch port-file && chown appuser:appuser port-file

USER appuser

EXPOSE 2020

CMD ["./bank-server", "2020", "port-file"]