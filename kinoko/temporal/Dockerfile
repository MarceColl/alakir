FROM debian:bookworm-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
       python3 ca-certificates \
    && rm -rf /var/lib/apt/lists/*
COPY kinoko/temporal/alakir /usr/local/bin/alakir
COPY kinoko/temporal/temporal_driver /usr/local/bin/temporal_driver
COPY kinoko/temporal/entrypoint.sh /usr/local/bin/entrypoint.sh
COPY kinoko/postgres-l2/s3_server.py /usr/local/bin/s3_server.py
RUN chmod +x /usr/local/bin/alakir /usr/local/bin/temporal_driver /usr/local/bin/entrypoint.sh /usr/local/bin/s3_server.py
WORKDIR /data
ENTRYPOINT ["/usr/local/bin/entrypoint.sh"]
