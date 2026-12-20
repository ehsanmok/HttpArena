# Stock nginx 1.27 for production-stack (TLS + HTTP/2, auth_request to authsvc).
FROM nginx:1.27-alpine

COPY nginx.conf /etc/nginx/nginx.conf

EXPOSE 8443/tcp

CMD ["sh", "-c", "W=$(nproc); exec nginx -g \"daemon off; worker_processes $W;\""]
