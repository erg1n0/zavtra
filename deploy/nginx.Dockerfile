FROM nginx:1.27.5

# Embed the tracked proxy config so deployment needs no config bind mount.
COPY deploy/nginx.conf /etc/nginx/conf.d/default.conf
