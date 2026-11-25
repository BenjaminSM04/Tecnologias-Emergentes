# Dashboard estatico servido por Nginx (hace proxy de /api y /health hacia la API)
FROM nginx:1.27-alpine
COPY frontend/nginx.conf /etc/nginx/conf.d/default.conf
COPY frontend/index.html frontend/styles.css frontend/app.js /usr/share/nginx/html/
COPY frontend/vendor /usr/share/nginx/html/vendor
EXPOSE 80
