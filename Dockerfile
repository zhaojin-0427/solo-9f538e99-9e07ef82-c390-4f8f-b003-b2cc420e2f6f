# syntax=docker/dockerfile:1
FROM node:22-alpine

WORKDIR /app
COPY package.json ./
COPY src ./src
COPY tests ./tests
# No npm install: the service uses only the Node standard library.

ENV NODE_ENV=production \
    DATA_DIR=/data \
    PORT=8080 \
    HOST=0.0.0.0

RUN mkdir -p /data && chown -R node:node /app /data
USER node
VOLUME ["/data"]
EXPOSE 8080

HEALTHCHECK --interval=5s --timeout=2s --start-period=5s --retries=10 \
  CMD node -e "fetch('http://127.0.0.1:'+(process.env.PORT||8080)+'/health').then(r=>process.exit(r.ok?0:1)).catch(()=>process.exit(1))"

CMD ["node", "src/main.js"]
