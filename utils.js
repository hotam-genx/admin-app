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

    const ok = await markInProgress(log);
    if (!ok) return;

    try {

        const payload = rms.prepareRequest(log);

        const resp = await rms.callExternalApi(payload, log);

        logger.info(`RMS response: ${JSON.stringify(resp)}`);

        // CASE 1: RMS timeout / network failure
        if (resp && resp.timeout === true) {

            await OtsLog.updateOne(
                { _id: log._id },
                {
                    $set: {
                        status: "processing",
                        remarks: resp.ResMsg || "RMS timeout",
                        modifiedAt: now()
                    },
                    $inc: {
                        retryCount: 1
                    }
                }
            );

            logger.warn(
                `RMS TIMEOUT: Transaction queued for retry | OTS Log ID: ${log._id}`
            );

            return;
        }

        // CASE 2: Invalid / empty response
        if (!resp || typeof resp !== "object") {
            throw new Error("Invalid RMS response");
        }

        // CASE 3: RMS successful response
        if (isDummyResponse(resp)) {
            await markSuccess(log);
            return;
        }

        // CASE 4: Other RMS responses
        const rc = String(resp.ResCode || "");
        const rm = String(resp.ResMsg || "");

        await incrementRetry(log, rc, rm);

    } catch (err) {

        logger.error(
            `OTS PROCESSING ERROR | ID: ${log._id} | Error: ${err.stack || err.message}`
        );

        // Restore processing status so cron can retry
        await OtsLog.updateOne(
            { _id: log._id, status: "in-progress" },
            {
                $set: {
                    status: "processing",
                    remarks: err.message,
                    modifiedAt: now()
                },
                $inc: {
                    retryCount: 1
                }
            }
        );
    }
}



async function incrementRetry(log, rc, rm) {

    const retry = (log.retryCount || 0) + 1;

    const update = {
        retryCount: retry,
        modifiedAt: now(),
        remarks: rm
    };

    if (retry >= MAX_RETRY) {
        update.status = "hold";
    } else {
        update.status = "processing";
    }

    let forceEvent = false;

    if (rm && rm.includes(
        "Error: Unexpected error during request processing. Error executing update for rawSQL:"
    )) {

        update.status = "success";
        forceEvent = true;

    } else if (rm && rm.includes("Error:  Case is already Registred")) {

        update.status = "failed";
    }

    // IMPORTANT: Update MongoDB BEFORE triggering event
    await OtsLog.updateOne(
        { _id: log._id },
        { $set: update }
    );

    logger.info(
        `OTS status updated | ID: ${log._id} | Status: ${update.status} | Retry: ${retry}`
    );

    // Trigger event only after MongoDB update
    if (forceEvent) {

        logger.info(
            `Pushing transaction ${log.externalTransactionId} to event forcefully`
        );

        try {
            await initiateEvent(log.externalTransactionId);
        } catch (err) {
            logger.error(
                `EVENT INITIATION ERROR | Transaction: ${log.externalTransactionId} | ${err.stack || err.message}`
            );
        }
    }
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
        {
            $set: {
                status: "success",
                modifiedAt: now()
            }
        }
    );

    logger.info(`OTS marked SUCCESS | ID: ${log._id}`);

    try {
        await initiateEvent(log.externalTransactionId);
    } catch (err) {
        logger.error(
            `Event initiation failed | Transaction: ${log.externalTransactionId} | ${err.message}`
        );
    }
}


async function initiateEvent(transactionId) {

    logger.info(`Processing transactionId=${transactionId}`);

    try {

        const stages = await Event.find({
            "payload.transactionId": transactionId
        }).lean();

        if (!stages || !stages.length) {
            logger.warn(`No event found for txn=${transactionId}`);
            return false;
        }

        const eventStage = await Event.findById(stages[0]._id).exec();

        if (!eventStage) {
            logger.warn(`Stage not found for txn=${transactionId}`);
            return false;
        }

        if (eventStage.status !== "IN_QUEUE") {
            logger.info(
                `Skipping transaction=${transactionId}, status=${eventStage.status}`
            );
            return true;
        }

        const result = await triggerEvent(eventStage._id);

        if (!result) {
            logger.error(
                `Empty trigger response | Transaction: ${transactionId}`
            );
            return false;
        }

        switch (result.status) {

            case 200:
                logger.info(
                    `Event published successfully | Transaction: ${transactionId}`
                );
                return true;

            case 404:
                logger.warn(`Event not found: ${JSON.stringify(result.message)}`);
                return false;

            case 400: {
                const message = typeof result.message === "string"
                    ? result.message
                    : JSON.stringify(result.message);

                if (message.includes("EPSREG scheme skipped")) {
                    logger.info("Scheme skipped, no action required");
                    return true;
                }

                if (message.includes("Event ignored")) {
                    logger.info(`Event already processed: ${message}`);
                    return true;
                }

                logger.warn(`Bad request: ${message}`);
                return false;
            }

            default:
                logger.error(
                    `Event trigger failed: ${JSON.stringify(result)}`
                );
                return false;
        }

    } catch (err) {

        logger.error(
            `INITIATE EVENT FAILED | Transaction: ${transactionId} | ${err.stack || err.message}`
        );

        return false;
    }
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
        {
            _id: log._id,
            status: "processing"
        },
        {
            $set: {
                status: "in-progress",
                modifiedAt: now()
            }
        }
    );

    return upd.modifiedCount === 1;
}

module.exports = {
    isNotToday, processSingle
}