FROM docker.io/library/rust:bookworm AS build
RUN apt-get update && apt-get install -y cmake protobuf-compiler
WORKDIR /build
ENV CARGO_PROFILE_DEV_DEBUG=0 CARGO_BUILD_JOBS=2
COPY Cargo.toml Cargo.lock ./
RUN mkdir src && echo 'fn main() {}' > src/main.rs && cargo build --locked && rm -r src
COPY src src
RUN touch src/main.rs && \
    VEDB_SCAN_BENCH=scalar cargo build --locked --features scan-bench && \
    cp target/debug/vedb /scalar && \
    VEDB_SCAN_BENCH=batch cargo build --locked --features scan-bench

FROM docker.io/library/postgres:18-bookworm
RUN apt-get update && apt-get install -y python3-venv && python3 -m venv /env
ENV PATH="/env/bin:${PATH}" PYTHONDONTWRITEBYTECODE=1
WORKDIR /work
COPY tests/requirements.txt .
RUN pip install -r requirements.txt psutil
COPY --from=build /scalar /scalar/vedb
COPY --from=build /build/target/debug/vedb target/debug/vedb
RUN mkdir /pressure && chown postgres /pressure
ENV TMPDIR=/pressure
COPY tests tests
USER postgres
ENTRYPOINT ["python","-u","tests/pressure.py"]
