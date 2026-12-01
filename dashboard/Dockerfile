FROM nginx:alpine

RUN apk add --no-cache openssl && \
    mkdir -p /etc/nginx/ssl && \
    openssl req -x509 -nodes -days 365 -newkey rsa:2048 \
      -keyout /etc/nginx/ssl/self.key \
      -out    /etc/nginx/ssl/self.crt \
      -subj   "/C=US/ST=Demo/L=Demo/O=DeployPulse/CN=localhost"

COPY nginx.conf /etc/nginx/conf.d/default.conf
COPY *.html /usr/share/nginx/html/
