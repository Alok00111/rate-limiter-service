# syntax=docker/dockerfile:1
FROM golang:1.24-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/ratelimiter ./cmd/ratelimiter

# Distroless: no shell or package manager, runs as non-root. ~20 MB image.
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/ratelimiter /ratelimiter
COPY rules.json /etc/ratelimiter/rules.json
ENV RULES_FILE=/etc/ratelimiter/rules.json LISTEN_ADDR=:8080
EXPOSE 8080
USER nonroot:nonroot
ENTRYPOINT ["/ratelimiter"]
