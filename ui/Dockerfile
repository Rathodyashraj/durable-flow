# Builds the UI and serves it with nginx, which also proxies the API to
# dfserver (or Envoy), so the browser talks to one origin.
FROM node:22.16-alpine AS build
WORKDIR /ui
COPY package.json package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY . .
RUN npm run build

FROM nginx:1.28-alpine
ENV DF_UPSTREAM=dfserver:7233
COPY nginx.conf.template /etc/nginx/templates/default.conf.template
COPY --from=build /ui/dist /usr/share/nginx/html
