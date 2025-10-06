import fs from "fs";
import csv from "csv-parser";
import { Kafka } from "kafkajs";

const kafka = new Kafka({ brokers: ["localhost:9092"] });
const producer = kafka.producer();
const topic = "trade-data";
const FILE = "../trades_data.csv";

async function run() {
  await producer.connect();
  console.log("Producer connected to Redpanda");

  const stream = fs.createReadStream(new URL(FILE, import.meta.url));
  const delay = (ms) => new Promise((r) => setTimeout(r, ms));
  let count = 0;

  stream
    .pipe(csv())
    .on("data", async (row) => {
      const payload = {
        token_address: row.token_address,
        price_in_sol: Number(row.price_in_sol),
        block_time: row.block_time,
        tx_hash: row.tx_hash || ""
      };
      try {
        await producer.send({
          topic,
          messages: [{ key: payload.token_address, value: JSON.stringify(payload) }]
        });
        count++;
        await delay(10);
      } catch (e) {
        console.error("Produce error:", e);
      }
    })
    .on("end", async () => {
      console.log(`Finished sending ${count} messages`);
      await producer.disconnect();
      process.exit(0);
    });
}

run().catch((e) => {
  console.error(e);
  process.exit(1);
});
