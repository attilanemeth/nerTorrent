# TODO pin digest
FROM debian:bookworm-slim

RUN apt-get update \
    && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends ca-certificates tini tzdata \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 1000 ntd \
    && useradd --uid 1000 --gid 1000 --create-home ntd \
    && install -d -o ntd -g ntd /config /downloads

ARG TARGETARCH
COPY --chmod=0755 context/${TARGETARCH}/ntd context/${TARGETARCH}/nt /usr/local/bin/
COPY --chmod=0644 context/${TARGETARCH}/LICENSE-* /usr/share/doc/ntd/
COPY --chmod=0755 entrypoint.sh /usr/local/bin/

VOLUME ["/config", "/downloads"]
EXPOSE 9091/tcp 6881/tcp 6881/udp
USER ntd
# The RPC listener can be disabled or moved in ntd.toml.
HEALTHCHECK NONE
ENTRYPOINT ["tini", "--", "/usr/local/bin/entrypoint.sh"]
