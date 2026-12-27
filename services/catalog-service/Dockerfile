FROM node:22-alpine AS base
WORKDIR /app

COPY package.json ./
COPY shared/package.json ./shared/
COPY services/catalog-service/package.json ./services/catalog-service/

RUN npm install --workspace=@blinkut/shared --workspace=@blinkut/catalog-service --omit=dev

COPY shared ./shared
COPY services/catalog-service ./services/catalog-service

EXPOSE 3001
CMD ["node", "services/catalog-service/src/index.js"]
