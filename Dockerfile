# Mission Control relay — production image.
# Base: node:22-alpine — Node 22 LTS (Jod). Alpine keeps the image small.
FROM node:22-alpine

WORKDIR /app

# Install relay dependencies first (layer-cache friendly: this layer only
# rebuilds when the manifests change, not when source code does).
COPY relay/package.json relay/package-lock.json ./relay/
RUN cd relay && npm ci --omit=dev

# Application code. .dockerignore keeps out node_modules, tests, .env,
# device keys, and runtime state.
COPY dashboard/ ./dashboard/
COPY relay/ ./relay/

# Writable state directory for JSON stores + device keypair.
# The image runs as the unprivileged "node" user; /app/state is owned by it.
RUN mkdir -p /app/state && chown -R node:node /app/state /app

USER node

ENV NODE_ENV=production \
    RELAY_BIND=0.0.0.0 \
    RELAY_STATE_DIR=/app/state

EXPOSE 3001

# Health check: /mc/status responds {"ok":true,...}. When RELAY_AUTH_TOKEN is
# set the auth gate requires it, so send it as X-Relay-Token when present.
HEALTHCHECK --interval=30s --timeout=5s --start-period=15s --retries=3 \
  CMD node -e "fetch('http://127.0.0.1:3001/mc/status',{headers:process.env.RELAY_AUTH_TOKEN?{'X-Relay-Token':process.env.RELAY_AUTH_TOKEN}:undefined}).then(r=>{if(!r.ok)process.exit(1)}).catch(()=>process.exit(1))"

CMD ["node", "relay/server.js"]
