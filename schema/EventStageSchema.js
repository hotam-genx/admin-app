const mongoose = require("mongoose");
mongoose.set('strictQuery', false);
const ResponseSchema = require('./ResponseSchema');
const EventStageSchema = new mongoose.Schema({
  _id: { type: String }, // You are using String IDs (UUID from Java)
  
  date: { type: Number, required: true }, // epoch time like 1766366027000
  
  type: { type: String, required: true }, // PaymentTransaction, IPDS, etc.

  status: { 
    type: String, 
    enum: ["NEW", "IN_QUEUE", "SUCCESS", "FAILED", "PROCESSING"], 
    default: "NEW" 
  },

  reason: { type: String }, // error / exception message

  payload: { type: Object, required: true }, // nested bill / consumer info

  response: { type: [ResponseSchema], default: [] },

  createdAt: { type: Date, default: Date.now },
  modifiedAt: { type: Date, default: Date.now }
}, {
  collection: "events_ots"
});

EventStageSchema.pre("save", function(next) {
  this.modifiedAt = new Date();
  next();
});

EventStageSchema.pre("updateOne", function(next) {
  this.set({ modifiedAt: new Date() });
  next();
});

module.exports = EventStageSchema;