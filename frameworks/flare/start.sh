#!/bin/sh
# One flare process per listener:
#   h1/ws/grpc-h2c :8080, h2c :8082, TLS h1/h2 :8443, TLS h1 :8081, QUIC h3 :8443
#   plus optional TLS-check listener on :9000 with live cert reload when /certs-tls is mounted.
trap 'kill $(jobs -p) 2>/dev/null; exit 0' TERM INT
export WORKERS=$(nproc)
MODE=plain PORT=8080 /app/bin/server &
MODE=plain PORT=8082 /app/bin/server &
MODE=tls PORT=8443 /app/bin/server &
MODE=tls PORT=8081 ALPN=http/1.1 /app/bin/server &
MODE=h3 PORT=8443 /app/bin/server &
if [ -f /certs-tls/server.crt ]; then
  WORKERS=2 MODE=tls PORT=9000 CERT_DIR=/certs-tls ALPN=http/1.1 RELOAD_CERTS=1 /app/bin/server &
fi
wait
