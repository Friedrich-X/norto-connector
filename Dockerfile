FROM --platform=$BUILDPLATFORM golang:1.27 AS build
ARG TARGETOS TARGETARCH VERSION=dev
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -ldflags "-s -w -X main.version=$VERSION" -o /out/ ./cmd/... \
 && mkdir /out/data

# Nur für die Testumgebung (test/compose.yml), nicht Teil des Releases.
FROM gcr.io/distroless/static-debian12:nonroot AS fake
COPY --from=build /out/norto-fake /norto-fake
ENTRYPOINT ["/norto-fake"]

FROM gcr.io/distroless/static-debian12:nonroot AS connector
COPY --from=build /out/norto-connector /norto-connector
COPY --from=build --chown=65532:65532 /out/data /data
WORKDIR /config
VOLUME /data
HEALTHCHECK --interval=5m --timeout=10s CMD ["/norto-connector", "status"]
ENTRYPOINT ["/norto-connector"]
CMD ["run"]
