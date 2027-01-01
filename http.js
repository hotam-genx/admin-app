
const axios = require("axios");
const qs = require("querystring");

let cachedToken = null;
let tokenExpiryTime = 0;

async function getAccessToken(forceRefresh = false) {
    const now = Date.now();

    if (!forceRefresh && cachedToken && now < tokenExpiryTime) {
        return cachedToken;
    }

    try {
        const response = await axios.post(
            process.env.TOKEN_URL,
            qs.stringify({ grant_type: "client_credentials" }),
            {
                headers: {
                    Authorization: "Basic " + process.env.TRANSACTION_B64,
                    "Content-Type": "application/x-www-form-urlencoded"
                },
                timeout: 60000
            }
        );

        const { access_token, expires_in } = response.data;

        if (!access_token) {
            throw new Error("Access token missing");
        }

        cachedToken = access_token;
        tokenExpiryTime = Date.now() +
            Math.max((Number(expires_in) || 60) - 60, 0) * 1000;

        console.log("New access token generated");

        return cachedToken;

    } catch (err) {
        console.error("TOKEN API FAILED:", {
            message: err.message,
            code: err.code,
            status: err.response ? err.response.status : null,
            response: err.response ? err.response.data : null
        });

        throw err;
    }
}

async function triggerEvent(eventId) {

    const url = `${process.env.TRANSACTION_URL}/${eventId}/trigger`;

    const requestConfig = token => ({
        params: {
            scheme: "EPSREG",
            sourceType: "RAPDRP"
        },
        headers: {
            Authorization: `Bearer ${token}`
        },
        timeout: 60000
    });

    try {
        let token = await getAccessToken();

        let response;

        try {
            response = await axios.post(
                url,
                null,
                requestConfig(token)
            );

        } catch (error) {

            if (error.response && error.response.status === 401) {

                console.warn("Token expired. Refreshing token...");

                token = await getAccessToken(true);

                response = await axios.post(
                    url,
                    null,
                    requestConfig(token)
                );

            } else {
                throw error;
            }
        }

        console.log("EVENT TRIGGER SUCCESS:", {
            eventId,
            status: response.status,
            response: response.data
        });

        return {
            success: true,
            status: response.status,
            message: response.data
        };

    } catch (error) {

        const status = error.response
            ? error.response.status
            : (error.code === "ECONNABORTED" ||
               error.code === "ETIMEDOUT" ? 408 : 500);

        const message = error.response
            ? error.response.data
            : error.message;

        console.error("EVENT TRIGGER FAILED:", {
            eventId,
            url,
            status,
            code: error.code,
            message
        });

        return {
            success: false,
            status,
            message,
            timeout: status === 408
        };
    }
}

module.exports = {
    getAccessToken,
    triggerEvent
};
