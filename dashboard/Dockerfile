# Stage 1: Build React + Vite + Tailwind frontend
FROM node:22-slim AS frontend-builder
WORKDIR /app/client
COPY client/package*.json ./
RUN npm ci
COPY client/ ./
RUN npm run build

# Stage 2: Install backend dependencies (DuckDB + Express)
FROM node:22-slim AS backend-builder
WORKDIR /app
COPY package*.json ./
RUN npm ci --omit=dev

# Stage 3: Production runtime
FROM node:22-slim
WORKDIR /app
ENV NODE_ENV=production
ENV PORT=3000

COPY --from=backend-builder /app/node_modules ./node_modules
COPY package*.json ./
COPY server ./server
COPY --from=frontend-builder /app/client/dist ./client/dist

USER node
EXPOSE 3000

CMD ["npm", "start"]
