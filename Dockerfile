# syntax=docker/dockerfile:1
#
# Multi-stage build (NFR5): dev deps and TypeScript sources never ship in the
# runtime image. Separate stages keep `npm ci` layer caching effective.

# ---------- deps: production dependencies only ----------
FROM node:20-alpine AS deps
WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci --omit=dev && npm cache clean --force

# ---------- build: compile TypeScript, copy the SQL schema next to it ----------
FROM node:20-alpine AS build
WORKDIR /app
COPY package.json package-lock.json ./
# Full install: typescript, types, eslint etc. live in devDependencies.
RUN npm ci
COPY tsconfig.json ./
COPY src ./src
# schema.sql is loaded at runtime via import.meta.url — it must sit next to
# the compiled db/migrate.js. tsc does not copy .sql files.
RUN npx tsc -p tsconfig.json --noEmit false \
  && mkdir -p dist/src/db && cp src/db/schema.sql dist/src/db/schema.sql \
  && rm -rf dist/tests

# ---------- runtime: what actually ships ----------
FROM node:20-alpine AS runtime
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
