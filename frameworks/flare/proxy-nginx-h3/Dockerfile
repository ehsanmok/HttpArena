# Stock nginx 1.27 (includes ngx_http_v3_module) for gateway-h3 (QUIC/HTTP/3 + TLS).
FROM nginx:1.27-alpine

COPY nginx.conf /etc/nginx/nginx.conf

EXPOSE 8443/tcp 8443/udp

CMD ["sh", "-c", "W=$(nproc); exec nginx -g \"daemon off; worker_processes $W;\""]
