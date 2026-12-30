const mongoose = require("mongoose");
mongoose.set('strictQuery', false);
const Logger = require("./logger");
const path = require("path");
const logger = new Logger({
    dir: path.dirname(__dirname + "/logs/OTS/"),
    dailyRotate: true,
});

const env = process.env;
const MONGO_URI = env.MONGO_URL;

const MAX_RETRY = 200;
const PARALLEL_LIMIT = 100;
const DAYS_AGO_3 = 65 * 24 * 60 * 60 * 1000;

const OtsLogSchema = require("./schema/OtsLogSchema");
const OtsLog = mongoose.model("OtsLog", OtsLogSchema);

const utils = require("./utils");

let isRunning = false;   // 🔒 LOCK

async function getRetryLogs() {
    const threeDaysAgo = new Date(Date.now() - DAYS_AGO_3);

    return OtsLog.find({
        status: { $in: ["processing"] },
        retryCount: { $lte: MAX_RETRY },
        timestamp: { $gte: threeDaysAgo.getTime() }
    })
        .sort({ timestamp: 1 })
        .lean();
}

async function runParallel(logs) {
    const pool = [];

    for (const log of logs) {
        const p = utils.processSingle(log).finally(() => {
            pool.splice(pool.indexOf(p), 1);
        });

        pool.push(p);

        if (pool.length >= PARALLEL_LIMIT) {
            await Promise.race(pool);
        }
    }

    await Promise.all(pool);
}

async function runJob(trigger = "SCHEDULER") {
    if (isRunning) {
        logger.warn(`[${trigger}] Job already running. Skipping...`);
        return { skipped: true };
    }

    isRunning = true;
    logger.info(`[${trigger}] OTS Job started`);

    try {
        if (mongoose.connection.readyState === 0) {
            await mongoose.connect(MONGO_URI, {
                readPreference: "secondaryPreferred",
                writeConcern: { w: "majority" },
            });
        }

        const logs = await getRetryLogs();
        const count = logs.length;
        if (count != 0) {
            logger.info(`[${trigger}] Logs found: ${logs.length}`);

            await runParallel(logs);

            logger.info(`[${trigger}] Job completed`);
            return { success: true, processed: logs.length };
        }

    } catch (err) {
        logger.error(`[${trigger}] Job failed`, err);
        return { error: err.message };
    } finally {
        isRunning = false; // 🔓 RELEASE LOCK
    }
}

module.exports = { runJob };
