const cron = require("node-cron");
const { runJob } = require("./otsScheduler");

cron.schedule("* * * * *", async () => {
    await runJob("CRON");
});

console.log("OTS Scheduler started (runs every minute)");
