// The cache of the Query-Engine made again when datapoints change: after the datapoints of an Orion dataset have been
// written (api/services/service.js, at the end of a notification), POST <cacheRefresh.queryEngineUrl>/cache/refresh
// { surveys } with the management password (managementSecret, the same in both configurations). The Query-Engine makes
// the cached queries of those surveys previous (kept) and runs them again in background: it answers at once (202).
// Off without cacheRefresh.queryEngineUrl or managementSecret. A failure is only logged (the notification is not
// failed): the old cache stays until the next refresh or a reset by hand.
// Sent with fetch, not with utils/httpClient: the status log saves the headers as they are, and the management password
// must not end up there.
const config = require("../config")
const logger = require("percocologger")

async function refreshQueryEngineCache(surveys) {
    const url = typeof config.cacheRefresh?.queryEngineUrl == "string" ? config.cacheRefresh.queryEngineUrl.trim().replace(/\/+$/, "") : ""
    const secret = typeof config.managementSecret == "string" ? config.managementSecret : ""
    const list = [...new Set((surveys || []).filter(s => typeof s == "string" && s))]
    if (!url || !secret || !list.length) {
        if (list.length)
            logger.debug(`Cache of the Query-Engine not refreshed (cacheRefresh.queryEngineUrl or managementSecret not set): ${list.join(", ")}`)
        return null
    }
    const timeout = Number(config.cacheRefresh.timeout) > 0 ? Number(config.cacheRefresh.timeout) : 30000
    try {
        const response = await fetch(url + "/cache/refresh", {
            method: "POST",
            headers: { "Content-Type": "application/json", "X-Management-Secret": secret },
            body: JSON.stringify({ surveys: list }),
            signal: AbortSignal.timeout(timeout)
        })
        const text = await response.text()
        if (!response.ok) {
            logger.warn(`Cache of the Query-Engine not refreshed for ${list.join(", ")}: ${response.status} ${text}`)
            return null
        }
        const answer = JSON.parse(text || "{}")
        logger.info(`Cache of the Query-Engine refreshed for ${list.join(", ")}: ${answer.queries ?? "?"} queries`)
        return answer
    }
    catch (error) {
        logger.warn(`Cache of the Query-Engine not refreshed for ${list.join(", ")}:`, error.message)
        return null
    }
}

module.exports = { refreshQueryEngineCache }
