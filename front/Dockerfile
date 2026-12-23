# ---- build: builds the SPA with Vite
FROM node:24-alpine AS build
WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci
COPY . .
RUN npm run build

# ---- runtime: nginx serves the static files and forwards /api to the API
# nginx-unprivileged: the same nginx, but it runs without root and listens on 8080
FROM nginxinc/nginx-unprivileged:1.30.6-alpine
COPY --chmod=644 nginx.conf /etc/nginx/conf.d/default.conf
COPY --from=build --chmod=755 /app/dist /usr/share/nginx/html
