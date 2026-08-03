FROM node:20-alpine

WORKDIR /usr/src/app

# Copy package management files
COPY package*.json ./

# Use npm install instead of npm ci so it works with or without package-lock.json
RUN npm install --only=production

# Copy all application code
COPY . .

EXPOSE 8080

ENV PORT=8080

CMD ["npm", "start"]