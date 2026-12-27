FROM node:22-alpine AS base
WORKDIR /app

COPY package.json ./
COPY shared/package.json ./shared/
COPY services/payment-service/package.json ./services/payment-service/

RUN npm install --workspace=@blinkut/shared --workspace=@blinkut/payment-service --omit=dev

COPY shared ./shared
COPY services/payment-service ./services/payment-service

EXPOSE 3004
CMD ["node", "services/payment-service/src/index.js"]
