# syntax=docker/dockerfile:1

FROM golang:1.26 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ENV CGO_ENABLED=0
RUN go build -trimpath -ldflags="-s -w" -o /out/sentinel ./cmd/sentinel \
 && go build -trimpath -ldflags="-s -w" -o /out/replay ./cmd/replay

FROM gcr.io/distroless/static-debian12:nonroot
WORKDIR /app
COPY --from=build /out/sentinel /out/replay /app/
COPY contracts /app/contracts
COPY baselines /app/baselines
USER nonroot:nonroot
EXPOSE 9100
ENTRYPOINT ["/app/sentinel"]
