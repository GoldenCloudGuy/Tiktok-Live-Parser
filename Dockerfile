FROM node:22-alpine

WORKDIR /app

COPY package*.json ./
RUN npm ci

COPY src ./src
COPY tsconfig.json ./
COPY tsdown.config.ts ./
COPY dashboard.mjs ./
COPY gift-coins.json ./

RUN npm run build
RUN npm prune --omit=dev

RUN mkdir -p /app/avatars

ENV PORT=8787
EXPOSE 8787

CMD ["node", "dashboard.mjs"]
