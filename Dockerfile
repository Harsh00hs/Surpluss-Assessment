FROM node:22-alpine
WORKDIR /app/backend
COPY backend/package.json backend/package-lock.json ./
RUN npm ci
WORKDIR /app/frontend
COPY frontend/package.json frontend/package-lock.json ./
RUN npm ci
WORKDIR /app
COPY . .
RUN npm --prefix backend run build && npm --prefix frontend run build
EXPOSE 3000 3001
