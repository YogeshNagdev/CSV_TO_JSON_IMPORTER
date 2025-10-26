# CSV -> JSON Importer

## Setup
1. Copy files into a folder `csv-to-json-importer`.
2. `npm install`
3. Create Postgres database and run `db.sql` (see pgAdmin steps below).
4. Copy `.env.example` to `.env` and update values.
5. Place CSV file at the path in `.env` (default: `./data/users.sample.csv`).

## Run
`npm start`

API endpoints:
- `POST /import` — body `{ "filePath": "/path/to/file.csv" }` to run import
- `GET /health` — simple health check

## Notes
- Custom CSV parser (no csv npm libraries).
- Stream-based reading + batch DB inserts for performance.
- Address and other nested properties stored as JSONB.
