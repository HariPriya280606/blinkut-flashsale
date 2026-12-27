FROM node:22-alpine AS base
WORKDIR /app

COPY package.json ./
COPY shared/package.json ./shared/
COPY services/api-gateway/package.json ./services/api-gateway/

RUN npm install --workspace=@blinkut/shared --workspace=@blinkut/api-gateway --omit=dev

COPY shared ./shared
COPY docs ./docs
COPY services/api-gateway ./services/api-gateway

EXPOSE 3000
CMD ["node", "services/api-gateway/src/index.js"]
