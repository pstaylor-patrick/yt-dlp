FROM node:22-bookworm-slim

WORKDIR /app

# Install yt-dlp from Debian packages to avoid pip/PEP668 hassles.
RUN apt-get update \
  && apt-get install -y --no-install-recommends yt-dlp ca-certificates \
  && rm -rf /var/lib/apt/lists/*

COPY package.json tsconfig.json drizzle.config.ts vitest.config.ts eslint.config.mjs ./

RUN npm install

COPY db ./db
COPY scrape-youtube ./scrape-youtube

ENV NODE_ENV=production

CMD ["npm", "run", "scrape:youtube"]
