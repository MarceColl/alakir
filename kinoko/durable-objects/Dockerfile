FROM debian:bookworm-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
       python3 ca-certificates \
    && rm -rf /var/lib/apt/lists/*
COPY kinoko/durable-objects/alakir /usr/local/bin/alakir
COPY kinoko/durable-objects/alakir_do_actors.wasm /usr/local/share/alakir_do_actors.wasm
COPY kinoko/durable-objects/entrypoint.sh /usr/local/bin/entrypoint.sh
COPY kinoko/durable-objects/driver.py /usr/local/bin/driver.py
COPY kinoko/postgres-l2/s3_server.py /usr/local/bin/s3_server.py
COPY kinoko/postgres-l2/node_agent.py /usr/local/bin/node_agent.py
RUN chmod +x /usr/local/bin/alakir /usr/local/bin/entrypoint.sh /usr/local/bin/driver.py /usr/local/bin/s3_server.py /usr/local/bin/node_agent.py
WORKDIR /data
ENTRYPOINT ["/usr/local/bin/entrypoint.sh"]
