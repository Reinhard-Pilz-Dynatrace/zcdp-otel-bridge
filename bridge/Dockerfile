# --- build stage ---
FROM golang:1.22 AS build
WORKDIR /src
COPY go.mod ./
RUN go mod download
COPY . .
RUN go mod tidy
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o /out/bridge ./cmd/bridge

# --- runtime stage ---
FROM gcr.io/distroless/base-debian12:nonroot
WORKDIR /app
COPY --from=build /out/bridge /app/bridge
COPY bridge-config.yaml /app/bridge-config.yaml
EXPOSE 8080
USER nonroot:nonroot
ENTRYPOINT ["/app/bridge"]
