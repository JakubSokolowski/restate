FROM restatedev/restate:latest

COPY restate1.toml /etc/restate/restate1.toml
COPY restate2.toml /etc/restate/restate2.toml
COPY restate3.toml /etc/restate/restate3.toml

RUN /usr/local/bin/restate-server --config-file /etc/restate/restate1.toml --dump-config >/dev/null \
    && /usr/local/bin/restate-server --config-file /etc/restate/restate2.toml --dump-config >/dev/null \
    && /usr/local/bin/restate-server --config-file /etc/restate/restate3.toml --dump-config >/dev/null

ENTRYPOINT ["/usr/local/bin/restate-server"]
