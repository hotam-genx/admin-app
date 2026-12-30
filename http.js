const axios = require("axios");
const qs = require("querystring");

let cachedToken = null;
let tokenExpiryTime = 0; // epoch ms

async function getAccessToken(forceRefresh = false) {
    const now = Date.now();

    // ✅ Reuse token if valid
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

        cachedToken = access_token;

        // subtract 60s buffer to avoid edge expiry
        tokenExpiryTime = now + (expires_in - 60) * 1000;

        console.log("🔐 New access token generated");

        return cachedToken;

    } catch (err) {
        console.error("❌ Token API failed:", err.response.data || err.message);
        throw err;
    }
}
async function triggerEvent(eventId) {
    const url = `${process.env.TRANSACTION_URL}/${eventId}/trigger`;

    try {
        // ✅ Get valid token (cached or fresh)
        const token = await getAccessToken();

        const response = await axios.post(
            url,
            null,
            {
                params: {
                    scheme: "EPSREG",
                    sourceType: "RAPDRP"
                },
                headers: {
                    Authorization: `Bearer ${token}`
                },
                timeout: 60000
            }
        );

        console.log("✅ Event triggered:", response.data);
        // return response.data;
        return {
            success: true,
            status: response.status,     // 200
            message: response.data
        };

    } catch (error) {

        // 🔁 Retry once if token expired
        if (error.response.status === 401) {
            console.warn("🔄 Token expired, regenerating...");

            const newToken = await getAccessToken(true);

            const retryResponse = await axios.post(
                url,
                null,
                {
                    params: {
                        scheme: "EPSREG",
                        sourceType: "RAPDRP"
                    },
                    headers: {
                        Authorization: `Bearer ${newToken}`
                    }
                }
            );

            // return retryResponse.data;
            return {
                success: true,
                status: response.status,     // 200
                message: response.data
            };
        }

        console.error(
            "❌ Trigger API failed:",
            error.response.status,
            error.response.data || error.message
        );
        // throw error;
        return {
            success: false,
            status: 500,     // 200
            message: error.message
        };
    }
}

module.exports = {
    getAccessToken, triggerEvent
}
