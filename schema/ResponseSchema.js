const mongoose = require("mongoose");
mongoose.set('strictQuery', false);
const ResponseSchema = new mongoose.Schema({
  transactionId: String,
  vanId: String,
  txnType: String,
  txnId: String,
  amount: Number,
  transactionTime: String,
  entityId: String,
  entityType: String,
  walletId: String,
  activity: String,
  receiptNo: String
}, { _id: false });

module.exports = ResponseSchema;