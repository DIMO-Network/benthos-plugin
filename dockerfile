FROM golang:1.24 AS build

WORKDIR /build
COPY . ./

RUN make dep
RUN make build

FROM gcr.io/distroless/static-debian13:nonroot AS final

LABEL maintainer="DIMO <hello@dimo.zone>"

USER nonroot:nonroot

COPY --from=build --chown=nonroot:nonroot /build/bin/benthos-plugin /
COPY --from=build --chown=nonroot:nonroot /build/sample-config.yaml /benthos.yaml

ENTRYPOINT ["/benthos-plugin"]

CMD ["-c", "/benthos.yaml"]