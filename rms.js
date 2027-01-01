const axios = require("axios");
const env = process.env;
const Logger = require("./logger");
const path = require("path");
const logger = new Logger({
    dir: path.dirname(__dirname + "/logs/OTS/"),
    dailyRotate: true,
});


async function callExternalApi(payload, log) {

    const discom = (log.discom || "").toUpperCase();

    const urls = {
        DVVNL: env.DVVNL,
        MVVNL: env.MVVNL,
        PVVNL: env.PVVNL,
        PUVVNL: env.PUVVNL,
        KESCO: env.KESCO
    };

    const url = urls[discom];

    if (!url) {
        return {
            ResCode: "-1",
            ResMsg: `Invalid DISCOM or URL: ${discom}`,
            timeout: false
        };
    }

    const auth = {
        username: env.RMS_USER,
        password: env.RMS_PWD
    };

    try {

        const resp = await axios.post(url, payload, {
            auth,
            timeout: 60000
        });

        logger.info(
            `URL: ${url}, payload: ${JSON.stringify(payload)}, response: ${JSON.stringify(resp.data)}`
        );

        return resp.data;

    } catch (err) {

        const isTimeout =
            err.code === "ECONNABORTED" ||
            err.code === "ETIMEDOUT";

        logger.error("RMS API FAILED: " + JSON.stringify({
            discom,
            url,
            accountId: log.accountId,
            code: err.code,
            status: err.response ? err.response.status : null,
            message: err.message,
            response: err.response ? err.response.data : null
        }));

        return {
            ResCode: "-1",
            ResMsg: err.response
                ? JSON.stringify(err.response.data)
                : err.message,
            timeout: isTimeout,
            retry: true
        };
    }
}

function prepareRequest(log) {
    const r = log.request || {};
    const g = v => (v == null || v === "0" ? "" : String(v));
    const h = v => (v == null ? "" : String(v));

    return {
        accountId: log.accountId,
        transitionMode: g(r.transitionMode),
        lpscAmount: h(r.lpscAmount),
        supplyTypeCode: g(r.supplyTypeCode),
        totalOutstandingAmt: g(r.totalOutstandingAmt),
        principalAmt: h(r.principalAmt),
        registrationFee: g(r.registrationFee),
        downPayment: h(r.downPayment),
        existingLoad: g(r.existingLoad),
        installmentAmt: g(r.installmentAmt),
        noOfInstallment: g(r.noOfInstallment),
        registrationoption:
            (r.registrationoption || r.registrationOption || "").toUpperCase(),
        lpscWaiveOff: h(r.lpscWaiveOff),
        //extraParm1: h(r.extraParm1),
        extraParm2: h(r.extraParm2),
        extraParm3: h(r.extraParm3),
        extraParm4: h(r.extraParm4),
        extraParm5: h(r.extraParm5),
        extraParm6: h(r.extraParm6),
        //extraParm7: h(r.extraParm7),
        // principaWaiveOff: h(r.principaWaiveOff),
        // principalAmt31: h(r.principalAmt31),
        totalPrincipalAmt: h(r.totalPrincipalAmt)
    };
}

module.exports = {
    callExternalApi, prepareRequest
}