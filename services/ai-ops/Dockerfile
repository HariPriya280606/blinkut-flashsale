FROM node:22-alpine AS base
WORKDIR /app

COPY package.json ./
COPY shared/package.json ./shared/
COPY services/ai-ops/package.json ./services/ai-ops/

RUN npm install --workspace=@blinkut/shared --workspace=@blinkut/ai-ops --omit=dev

COPY shared ./shared
COPY services/ai-ops ./services/ai-ops

EXPOSE 3006
CMD ["node", "services/ai-ops/src/index.js"]
