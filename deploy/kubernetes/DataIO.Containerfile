FROM docker.io/library/rust:bookworm@sha256:ee8a3230f0354f37138a93947f3e75893448215e160623e125340aa2da114b1d AS build
COPY deploy/kubernetes/packages.sh /tmp/packages.sh
RUN sh /tmp/packages.sh protobuf-compiler cmake python3
WORKDIR /build
COPY Cargo.toml Cargo.lock ./
COPY src/ src/
RUN CARGO_PROFILE_DEV_DEBUG=0 cargo test --jobs 2 --locked --lib --features data-io-bench --no-run --message-format=json > artifacts && \
    python3 -c 'import json,shutil; exe, = [v["executable"] for v in map(json.loads, open("artifacts")) if v.get("executable")]; shutil.copy(exe, "/volume-test")'

FROM docker.io/library/debian:bookworm-slim@sha256:8fc23199a66929a35c183c2592c022cd5a99f07fd512fc0e1b9cee4b7329fe2c
COPY --from=build /volume-test /volume-test
ENTRYPOINT ["/volume-test"]
