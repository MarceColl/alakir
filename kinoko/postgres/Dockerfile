FROM debian:bookworm-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
       postgresql-15 postgresql-client-15 python3 python3-psycopg2 ca-certificates \
    && rm -rf /var/lib/apt/lists/*
ENV PATH="/usr/lib/postgresql/15/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
COPY kinoko/postgres/alakir /usr/local/bin/alakir
COPY kinoko/postgres/entrypoint.sh /usr/local/bin/entrypoint.sh
COPY kinoko/postgres/driver.py /usr/local/bin/driver.py
RUN chmod +x /usr/local/bin/alakir /usr/local/bin/entrypoint.sh /usr/local/bin/driver.py
WORKDIR /data
ENTRYPOINT ["/usr/local/bin/entrypoint.sh"]
