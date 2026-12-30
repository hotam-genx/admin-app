const mongoose = require("mongoose");
mongoose.set("strictQuery", false);

const EventSchema = new mongoose.Schema(
  {
    _id: {
      type: String,
      required: true
    },

    // MUST be STRING formatted date (Java @JsonFormat)
    date: {
      type: String,
      required: true
      // example: "23-12-2025 10:45:12"
    },

    type: {
      type: String,
      required: true
    },

    status: {
      type: String,
      enum: ["IN_QUEUE", "SUCCESS", "FAILED", "PROCESSING"]
    },

    reason: {
      type: String
    },

    payload: {
      type: Object,
      required: true
    },

    response: {
      type: Object
    },

    statusCode: {
      type: Number   // HttpStatus stored as number
    },

    createdAt: {
      type: Date,
      default: Date.now
    },

    modifiedAt: {
      type: Date,
      default: Date.now
    },

    // REQUIRED for Spring Mongo
    _class: {
      type: String,
      default: "com.uppcl.wallet.event.Event"
    }
  },
  {
    collection: "events",
    versionKey: false
  }
);

// Auto-update modifiedAt
EventSchema.pre("save", function (next) {
  this.modifiedAt = new Date();
  next();
});

EventSchema.pre("updateOne", function (next) {
  this.set({ modifiedAt: new Date() });
  next();
});

module.exports = EventSchema;
