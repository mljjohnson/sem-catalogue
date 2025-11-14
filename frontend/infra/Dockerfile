FROM node:22.21.0-alpine
WORKDIR /usr/src/app
ARG FE_ENV

# Update Alpine packages to fix OpenSSL CVEs
RUN apk update && apk upgrade --no-cache

COPY package*.json ./
RUN npm install
COPY . .
RUN if echo "$FE_ENV" | grep -q "staging"; then \
      cp .env.staging .env.production && cp .env.staging .env; \
    fi
EXPOSE 3009
RUN npm run build
CMD ["npm", "start"]
