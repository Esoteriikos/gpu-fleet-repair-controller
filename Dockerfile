# Built on the host first (make images), so the image needs no Go toolchain.
FROM gcr.io/distroless/static-debian12:nonroot
ARG BIN
COPY bin/linux/${BIN} /app
COPY hack/devfleet/scenarios /scenarios
USER 65532:65532
ENTRYPOINT ["/app"]
