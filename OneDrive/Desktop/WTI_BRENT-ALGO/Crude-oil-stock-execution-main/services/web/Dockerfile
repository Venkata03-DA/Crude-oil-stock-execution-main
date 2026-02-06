FROM nginx:1.25-alpine

RUN apk add --no-cache tzdata

COPY services/web/public /usr/share/nginx/html
COPY services/web/nginx.conf /etc/nginx/conf.d/default.conf
