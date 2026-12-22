FROM node:20-alpine AS build

# 构建代理仅保留为 ARG，不持久化写入镜像 ENV
ARG HTTP_PROXY
ARG HTTPS_PROXY

WORKDIR /app
COPY package.json package-lock.json* ./
RUN npm ci || npm install
COPY index.html tsconfig.json vite.config.ts nginx.conf ./
COPY src ./src
RUN npm run build

FROM nginx:alpine
COPY --from=build /app/dist /usr/share/nginx/html
COPY nginx.conf /etc/nginx/conf.d/default.conf
EXPOSE 3000
CMD ["nginx", "-g", "daemon off;"]
