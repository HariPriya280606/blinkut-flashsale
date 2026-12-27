FROM node:22-alpine AS base
WORKDIR /app

COPY package.json ./
COPY shared/package.json ./shared/
COPY services/inventory-service/package.json ./services/inventory-service/

RUN npm install --workspace=@blinkut/shared --workspace=@blinkut/inventory-service --omit=dev

COPY shared ./shared
COPY db ./db
COPY services/inventory-service ./services/inventory-service

EXPOSE 3002
CMD ["node", "services/inventory-service/src/index.js"]
