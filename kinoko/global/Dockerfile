FROM debian:bookworm-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
       python3 python3-psycopg2 ca-certificates openssl \
    && rm -rf /var/lib/apt/lists/*
COPY kinoko/global/alakir-prev /usr/local/bin/alakir-prev
COPY kinoko/global/alakir-next /usr/local/bin/alakir-next
RUN ln -sf /usr/local/bin/alakir-next /usr/local/bin/alakir
COPY kinoko/temporal/temporal_driver /usr/local/bin/temporal_driver
COPY kinoko/durable-objects/alakir_do_actors.wasm /usr/local/share/alakir_do_actors.wasm
COPY kinoko/ci/fake_nix.py /usr/local/bin/nix
COPY kinoko/postgres/s3_server.py /usr/local/bin/s3_server.py
COPY kinoko/postgres/node_agent.py /usr/local/bin/node_agent.py
COPY kinoko/global/node_supervisor.py /usr/local/bin/node_supervisor.py
COPY kinoko/ci/driver.py /usr/local/bin/driver_ci.py
COPY kinoko/durable-objects/driver.py /usr/local/bin/driver_do.py
COPY kinoko/chubby/driver.py /usr/local/bin/driver_chubby.py
COPY kinoko/postgres/driver.py /usr/local/bin/driver_pg.py
COPY kinoko/global/entrypoint.sh /usr/local/bin/entrypoint.sh
COPY kinoko/global/client_entrypoint.sh /usr/local/bin/client_entrypoint.sh
COPY kinoko/global/driver.py /usr/local/bin/driver_global.py
RUN chmod +x \
    /usr/local/bin/alakir-prev \
    /usr/local/bin/alakir-next \
    /usr/local/bin/temporal_driver \
    /usr/local/bin/nix \
    /usr/local/bin/s3_server.py \
    /usr/local/bin/node_agent.py \
    /usr/local/bin/node_supervisor.py \
    /usr/local/bin/driver_ci.py \
    /usr/local/bin/driver_do.py \
    /usr/local/bin/driver_chubby.py \
    /usr/local/bin/driver_pg.py \
    /usr/local/bin/entrypoint.sh \
    /usr/local/bin/client_entrypoint.sh \
    /usr/local/bin/driver_global.py
RUN mkdir -p /nix/store /data
WORKDIR /data
ENTRYPOINT ["python3", "/usr/local/bin/node_supervisor.py"]
