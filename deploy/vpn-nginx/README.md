# Nginx deployment for public NedoNews MCP

`vpn-nginx-decoy` монтирует только `nginx.conf` в контейнер. Rate-limit policy находится в этом файле рядом с public MCP route, поэтому перед reload достаточно проверить конфигурацию внутри контейнера:

```sh
podman exec vpn-nginx-decoy nginx -t
podman exec vpn-nginx-decoy nginx -s reload
```

Настраивать `rate`, `burst` и connection limit нужно в `deploy/vpn-nginx/nginx.conf`, затем выкладывать именно этот mounted config.

The committed starting policy is deliberately soft:

- 600 requests/minute/IP sustained (staging candidate; previously 300);
- burst of 600 requests with `nodelay`;
- 40 simultaneous connections/IP;
- 8 simultaneous connections across the public MCP virtual host.

The endpoint and Nginx both enforce a 64 KiB request-body limit. Nginx retains the 15-second body timeout and the connection guardrails. The 650-second upstream read timeout covers the 630-second application deadline (at most five 120-second subtitle downloads plus overhead). PostgreSQL statement and lock timeouts stay unchanged. MCP clients may impose a shorter timeout independently; transcript pagination keeps cached continuation requests short.

This is a sustained per-IP HTTP budget, not additional parallelism or larger
result pages. Keep the existing burst, global concurrency limit, statement
deadlines, response/page bounds, and media concurrency while testing. Compare
429 rates, tail latency, and database-pool wait before promoting the candidate.

The public RMCP endpoint in this release does not authenticate individual
users. Rate-limit tiers must not depend on unverified request headers or on
the mere presence of credentials. A future authenticated endpoint can give a
verified principal its own budget (start staging at 1200 requests/minute per
principal), while retaining the shared resource and egress limits. That tier
is not enabled by this configuration.
