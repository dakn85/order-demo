FROM node:20-alpine
WORKDIR /app
COPY package.json ./
RUN npm install --omit=dev
COPY services ./services
CMD ["node", "services/order-service.js"]

