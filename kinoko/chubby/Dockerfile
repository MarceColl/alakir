FROM debian:bookworm-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends python3 ca-certificates \
    && rm -rf /var/lib/apt/lists/*
COPY kinoko/chubby/alakir /usr/local/bin/alakir
COPY kinoko/chubby/entrypoint.sh /usr/local/bin/entrypoint.sh
COPY kinoko/chubby/driver.py /usr/local/bin/driver.py
COPY kinoko/chubby/node_agent.py /usr/local/bin/node_agent.py
RUN chmod +x /usr/local/bin/alakir /usr/local/bin/entrypoint.sh /usr/local/bin/driver.py /usr/local/bin/node_agent.py
WORKDIR /data
ENTRYPOINT ["/usr/local/bin/entrypoint.sh"]
