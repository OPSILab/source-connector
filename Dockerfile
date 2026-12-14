FROM node:24-alpine
WORKDIR /app
COPY . . 
#COPY ../utils ../utils
RUN npm ci --omit=dev
# The drivers of Snowflake and BigQuery are not in package.json (large, about 130 MB): only where those databases are
# read, e.g. SQL_DRIVERS=snowflake-sdk in the .env next to docker-compose.yml, or
#   docker compose build --build-arg SQL_DRIVERS="snowflake-sdk @google-cloud/bigquery"
ARG SQL_DRIVERS=""
RUN if [ -n "$SQL_DRIVERS" ]; then npm install --no-save --omit=dev --no-audit --no-fund $SQL_DRIVERS; fi
COPY ./token.template.js ./token.js
CMD ["node", "index"]