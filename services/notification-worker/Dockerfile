FROM node:22-alpine AS base
WORKDIR /app

COPY package.json ./
COPY shared/package.json ./shared/
COPY services/notification-worker/package.json ./services/notification-worker/

RUN npm install --workspace=@blinkut/shared --workspace=@blinkut/notification-worker --omit=dev

COPY shared ./shared
COPY services/notification-worker ./services/notification-worker

EXPOSE 3005
CMD ["node", "services/notification-worker/src/index.js"]
