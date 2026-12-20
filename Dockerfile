# syntax=docker/dockerfile:1
#
# Multi-stage build (NFR5): dev deps and TypeScript sources never ship in the
# runtime image. Separate stages keep `npm ci` layer caching effective.

# ---------- deps: production dependencies only ----------
FROM node:24-alpine AS deps
WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci --omit=dev && npm cache clean --force

# ---------- build: compile TypeScript, copy the SQL schema next to it ----------
FROM node:24-alpine AS build
WORKDIR /app
COPY package.json package-lock.json ./
# Full install: typescript, types, eslint etc. live in devDependencies.
RUN npm ci
COPY tsconfig.json ./
COPY src ./src
# The standard build places all SQL migrations beside the compiled runner.
RUN npm run build

# ---------- runtime: what actually ships ----------
FROM node:24-alpine AS runtime
ENV NODE_ENV=production
WORKDIR /app
RUN addgroup -S nds && adduser -S nds -G nds
COPY --from=deps /app/node_modules ./node_modules
COPY --from=build /app/dist ./dist
COPY package.json ./
USER nds
EXPOSE 3000
# Entry command is set by compose per service (api | worker | migrate);
# default to the API for `docker run`.
CMD ["node", "dist/src/api/index.js"]
