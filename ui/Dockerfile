# ui/Dockerfile
# Build the static bundle with Node, serve it with unprivileged nginx (port
# UI_HTTP_PORT, default 8080). Build context: the repository root.

ARG NODE_IMAGE=node:22.23.4-alpine3.24
ARG NGINX_IMAGE=nginxinc/nginx-unprivileged:1.30.6-alpine3.24

FROM ${NODE_IMAGE} AS build
WORKDIR /app
COPY ui/package.json ui/package-lock.json ui/.npmrc ./
RUN npm ci
COPY ui/ ./
RUN npm run build

FROM ${NGINX_IMAGE}
COPY ui/nginx/default.conf.template /etc/nginx/templates/default.conf.template
COPY --from=build /app/dist /usr/share/nginx/html
ENV UI_HTTP_PORT=8080 NGINX_ENTRYPOINT_LOCAL_RESOLVERS=1
EXPOSE 8080