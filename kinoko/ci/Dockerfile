FROM --platform=linux/amd64 debian:bookworm-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
       python3 ca-certificates openssl \
    && rm -rf /var/lib/apt/lists/*
COPY kinoko/ci/alakir /usr/local/bin/alakir
COPY kinoko/ci/entrypoint.sh /usr/local/bin/entrypoint.sh
COPY kinoko/ci/fake_nix.py /usr/local/bin/nix
COPY kinoko/ci/driver.py /usr/local/bin/driver.py
COPY kinoko/postgres/s3_server.py /usr/local/bin/s3_server.py
RUN chmod +x /usr/local/bin/alakir /usr/local/bin/entrypoint.sh /usr/local/bin/nix /usr/local/bin/driver.py /usr/local/bin/s3_server.py \
    && mkdir -p /nix/store
WORKDIR /data
ENTRYPOINT ["/usr/local/bin/entrypoint.sh"]
