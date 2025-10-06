# newProject1 - Real-time RSI pipeline (Redpanda + Rust + NextJS)

This archive contains a complete starter project with:
- Docker Compose for Redpanda + Console
- ingestion/ (Node.js) — CSV -> Redpanda (kafkajs)
- backend/ (Rust) — consumes trade-data, computes 14-period RSI, publishes rsi-data and broadcasts via WebSocket
- frontend/ (Next.js + TypeScript) — Recharts-based dashboard that connects via WebSocket

## Quick start (development)
1. Start Redpanda:
   ```
   docker-compose up -d
   ```
   Open Console at http://localhost:8080 and create topics `trade-data` and `rsi-data`.

2. Start ingestion (publish CSV -> trade-data):
   ```
   cd ingestion
   npm install
   npm start
   ```

3. Start backend (Rust):
   ```
   cd backend
   cargo build
   cargo run
   ```

4. Start frontend:
   ```
   cd frontend
   npm install
   npm run dev
   ```
   Open http://localhost:3000

## Note about the sample CSV
This package includes a **sample** `trades_data.csv` formatted similarly to pump.fun data. If you have an actual CSV from pump.fun, replace `trades_data.csv` in the project root with your real file.

## Troubleshooting
- If Rust `rdkafka` fails to compile, install `librdkafka` on your system (Ubuntu/Debian: `sudo apt-get install -y librdkafka-dev`).
- If you prefer to avoid building Rust locally, you can swap the backend with a Node.js consumer (ask me and I can provide that).

