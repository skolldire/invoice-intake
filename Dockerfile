# One image for every environment and role; INVOICE_INTAKE_ENV and
# INVOICE_INTAKE_ROLES decide what it runs.
FROM golang:1.27.4 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod GOWORK=off go mod download
COPY . .
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    GOWORK=off CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/invoice-intake ./cmd/invoice-intake

FROM scratch
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=build /out/invoice-intake /app/invoice-intake
COPY deploy/config /app/deploy/config
WORKDIR /app
USER 65532:65532
EXPOSE 8080 8081
ENTRYPOINT ["/app/invoice-intake"]
