FROM golang:1.27.3-bookworm AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ENV CGO_ENABLED=0
RUN go build -trimpath -o /out/ . ./cmd/...

FROM scratch AS gateway
COPY --from=build /out/vyshmarket /app
USER 65532:65532
ENTRYPOINT ["/app"]

FROM scratch AS orders
COPY --from=build /out/orders /app
USER 65532:65532
ENTRYPOINT ["/app"]

FROM scratch AS payments
COPY --from=build /out/payments /app
USER 65532:65532
ENTRYPOINT ["/app"]
