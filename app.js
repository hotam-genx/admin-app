require('dotenv').config();

const mongoose = require("mongoose");
mongoose.set('strictQuery', false);
const express = require("express");
const { runJob } = require("./otsScheduler");
const { connectProducer } = require('./kafka');
const env = process.env;
const cron = require("node-cron");

const app = express();
app.use(express.json());

app.get("/api/ots/run", async (req, res) => {
  const result = await runJob("MANUAL_API");
  res.json(result);
});

app.get("/health", (req, res) => {
  res.send("OK");
});

const PORT = env.PORT || 3000;
async function startApp() {
  try {
    console.log("🔌 Connecting Kafka producer...");
    await connectProducer();

    // OPTIONAL (recommended): Mongo warm-up
    if (mongoose.connection.readyState === 0) {
      console.log("🔌 Connecting Mongo...");
      await mongoose.connect(env.MONGO_URL, {
        readPreference: "secondaryPreferred",
        writeConcern: { w: "majority" }
      });
      console.log("✅ Mongo connected");

      cron.schedule("*/10 * * * * *", async () => {
        await runJob("CRON");
      });

      console.log("OTS Scheduler started (runs every 10 seconds)");
    }

    app.listen(PORT, () => {
      console.log(`🚀 API running on port ${PORT}`);
    });

  } catch (err) {
    console.error("❌ Application startup failed", err);
    process.exit(1); // Fail fast
  }
}

startApp();

