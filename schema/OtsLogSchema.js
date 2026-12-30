const mongoose = require("mongoose");
mongoose.set('strictQuery', false);
const OtsLogSchema = new mongoose.Schema({
    accountId: String,
    status: { type: String },
    apiName: String,
    discom: String,
    mobile: String,
    caseId: String,
    createdAt: String, // stored as raw string in DB
    modifiedTime: Date, // ISO Date
    request: { type: Object },
    response: { type: Object },
    retryCount: { type: Number, default: 0 },
    timestamp: Number,
    url: String,
    externalTransactionId: String,
    remarks: String
}, { collection: "ots_logs" });

module.exports = OtsLogSchema;