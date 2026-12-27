FROM node:22-alpine AS base
WORKDIR /app

COPY package.json ./
COPY shared/package.json ./shared/
COPY services/checkout-service/package.json ./services/checkout-service/

RUN npm install --workspace=@blinkut/shared --workspace=@blinkut/checkout-service --omit=dev

COPY shared ./shared
COPY services/checkout-service ./services/checkout-service

EXPOSE 3003
CMD ["node", "services/checkout-service/src/index.js"]
