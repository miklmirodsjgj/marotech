FROM node:20-alpine
WORKDIR /app
COPY package.json package-lock.json* ./
RUN npm install --omit=dev
COPY server.cjs generate-keys.cjs ./
ENV PORT=8090
EXPOSE 8090
CMD ["node", "server.cjs"]
