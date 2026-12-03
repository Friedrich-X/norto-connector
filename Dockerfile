FROM --platform=$BUILDPLATFORM golang:1.27@sha256:6c84d962396dfb090cedb41e7ec9e9f979888641bb159a317a2bcb11c4f99bd5 AS build
ARG TARGETOS TARGETARCH VERSION=dev SIGNING_KEY=
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -ldflags "-s -w -X main.version=$VERSION -X github.com/Friedrich-X/norto-connector/internal/transport.BuiltinSigningKey=$SIGNING_KEY" -o /out/ ./cmd/... \
 && mkdir -m 700 /out/data

# Test setup only (test/compose.yml), not part of the release.
FROM gcr.io/distroless/static-debian12:nonroot@sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab AS fake
COPY --from=build /out/norto-fake /norto-fake
ENTRYPOINT ["/norto-fake"]

FROM gcr.io/distroless/static-debian12:nonroot@sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab AS connector
COPY --from=build /out/norto-connector /norto-connector
COPY --from=build --chown=65532:65532 /out/data /data
WORKDIR /config
VOLUME /data
HEALTHCHECK --interval=5m --timeout=10s CMD ["/norto-connector", "status"]
ENTRYPOINT ["/norto-connector"]
CMD ["run"]
