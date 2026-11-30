FROM node:22-slim

WORKDIR /app
COPY package.json /app/package.json
RUN npm install --omit=dev
COPY worker.mjs /app/worker.mjs

EXPOSE 9080
ENTRYPOINT ["node", "/app/worker.mjs"]
