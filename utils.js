const rms = require('./rms');
const mongoose = require("mongoose");
mongoose.set('strictQuery', false);
const EventSchema = require('./schema/EventSchema');
const EventStageSchema = require('./schema/EventStageSchema');
const Event = mongoose.model("Event", EventSchema);
const EventStage = mongoose.model("EventStage", EventStageSchema);
const { sendToKafka } = require("./kafka");
const OtsLogSchema = require("./schema/OtsLogSchema");
const OtsLog = mongoose.model("OtsLog", OtsLogSchema);
const MAX_RETRY = 200;
const Logger = require("./logger");
const path = require("path");
const logger = new Logger({
    dir: path.dirname(__dirname + "/logs/OTS/"),
    dailyRotate: true,
});
const { getAccessToken, triggerEvent } = require('./http');

const todayStr = new Date().toISOString().slice(0, 10); // YYYY-MM-DD

function isNotToday(ts) {
    const d = new Date(ts).toISOString().slice(0, 10);
    return d !== todayStr;
}

async function processSingle(log) {
    // if (!utils.isNotToday(log.timestamp)) return; // skip today

    const ok = await markInProgress(log);
    if (!ok) return;

    const payload = rms.prepareRequest(log);
    const resp = await rms.callExternalApi(payload, log);

    logger.info(`RMS response: ${JSON.stringify(resp)}`);

    if (resp && resp.timeout === true) {

        await OtsLog.updateOne(
            { _id: log._id },
            {
                $set: {
                    status: "processing",
                    updatedAt: new Date()
                },
                $inc: {
                    retryCount: 1
                }
            }
        );

        logger.info(
            `RMS timeout: Transaction moved back for retry | OTS Log ID: ${log._id}`
        );

        return;
    }

    // Continue existing RMS response processing below...

    if (isDummyResponse(resp)) {
        await markSuccess(log);
    } else {
        const rc = String(resp.ResCode || "");
        const rm = String(resp.ResMsg || "");
        await incrementRetry(log, rc, rm);
    }
}

async function incrementRetry(log, rc, rm) {
    const retry = (log.retryCount || 0) + 1;
    const update = { retryCount: retry, modifiedAt: now() };

    if (retry >= MAX_RETRY) {
        update.status = "hold";
    } else {
        update.status = "processing"
    }
    if (rm) {
        update.remarks = rm;
        if (rm.includes("Error: Unexpected error during request processing. Error executing update for rawSQL:")) {
            update.status = "success";
            logger.info(`Pushing transaction ${log.externalTransactionId} to event forcefully`)
            await initiateEvent(log.externalTransactionId);
        }
        if (rm.includes("Error:  Case is already Registred")) {
            update.status = "failed";
        }
    }

    await OtsLog.updateOne({ _id: log._id }, { $set: update });
}

// ------------- Validate Response -------------
function isDummyResponse(body) {
    if (!body) return false;
    const rc = String(body.ResCode || "");
    const rm = String(body.ResMsg || "");
    return rc === "1" && rm.toLowerCase() === "success";
}

// ------------- Call External API -------------


// ------------- Mark Success ------------------
async function markSuccess(log) {
    await OtsLog.updateOne(
        { _id: log._id },
        { $set: { status: "success", modifiedAt: now() } }
    );
    initiateEvent(log.externalTransactionId)
}

async function initiateEvent(transactionId) {
    logger.info(`Processing transactionId=${transactionId}`);

    // Step-1: find staged events
    const stages = await Event.find({ "payload.transactionId": transactionId }).lean();

    if (!stages || !stages.length) {
        logger.warn(`No event found for txn=${transactionId}`);
        return;
    }

    const eventStage = stages[0];
    const id = eventStage._id;

    // Step-2: Load fresh stage doc
    const stageDoc = await Event.findById(id).exec();
    if (!stageDoc) {
        logger.warn(`Stage not found by ID=${id}`);
        return;
    }

    if (stageDoc.status !== "IN_QUEUE") {
        logger.info(`Skipping transaction=${transactionId}, status=${stageDoc.status}`);
        return;
    }

    const result = await triggerEvent(id);

    switch (result.status) {

        case 200:
            logger.info("✅ Event published successfully");
            break;

        case 404:
            logger.warn("❌ Event not found:", result.message);
            break;

        case 400:
            if (result.message.includes("EPSREG scheme skipped")) {
                logger.info("ℹ️ Scheme skipped, no action required");
            } else if (result.message.includes("Event ignored")) {
                logger.info("ℹ️ Event already processed:", result.message);
            } else {
                logger.warn("⚠️ Bad request:", result.message);
            }
            break;

        default:
            logger.error("🔥 Unexpected error:", result);
    }


    logger.info(`Event published and updated successfully txn=${transactionId}`);
}

async function publishEvent(eventPayload) {
    try {
        const OK = await sendToKafka("payment-rapdrp-queue", eventPayload);
        return OK;
    } catch (err) {
        console.error("Kafka send failed:", err);
        return false;
    }
}

function now() {
    const d = new Date();
    return d.toISOString().replace("T", " ").slice(0, 19);
}

async function markInProgress(log) {
    const upd = await OtsLog.updateOne(
        { _id: log._id, status: { $in: ["processing"] } },
        { $set: { status: "in-progress", modifiedAt: now() } },
        { writeConcern: { w: 1 } }
    );
    return upd.modifiedCount === 1;
}

module.exports = {
    isNotToday, processSingle
}