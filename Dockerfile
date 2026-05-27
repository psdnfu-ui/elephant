# elephant v0.11.0 — Docker 镜像
# 构建: docker build -t elephant:0.11.0 .
# 运行: docker run -v $(pwd):/data elephant:0.11.0 run /data/pipeline.yaml

FROM rust:1.85-slim-bookworm AS builder
RUN apt-get update && apt-get install -y pkg-config libssl-dev && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY . .
RUN cargo build --release && strip target/release/elephant

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y ca-certificates && rm -rf /var/lib/apt/lists/*
COPY --from=builder /app/target/release/elephant /usr/local/bin/elephant
ENTRYPOINT ["elephant"]
CMD ["--help"]
