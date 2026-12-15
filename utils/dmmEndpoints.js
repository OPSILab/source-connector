// The addresses of the APIs of the Data Model Mapper. For each one: its key in the config when it is set (e.g.
// mapEndpoint: "http://dmm:5500/api/map/transform", behind a proxy with other paths), else dmmBaseUrl + its path
// (dmmBaseUrl: "http://dmm:5500" -> http://dmm:5500/api/map/transform), else the address used before dmmBaseUrl
// existed (http://localhost:5500/... for those that had one; none for mapEndpoint and parseEndpoint).
//   endpoint("mapEndpoint") -> "http://dmm:5500/api/map/transform"
// Read at every call: a change of the config (the tests) applies at once.
const config = require("../config")

const PATHS = {
    mapEndpoint: "/api/map/transform",
    parseEndpoint: "/api/parse",
    getMapEndpoint: "/api/map",
    sessionEndpoint: "/api/output?",
    reportEndpoint: "/api/reportSync",
    feedbackEndpoint: "/api/feedback"
}
const BEFORE = {
    getMapEndpoint: "http://localhost:5500/api/map",
    sessionEndpoint: "http://localhost:5500/api/output?",
    reportEndpoint: "http://localhost:5500/api/reportSync",
    feedbackEndpoint: "http://localhost:5500/api/feedback"
}

const text = value => typeof value == "string" ? value.trim() : ""

function endpoint(key) {
    if (!PATHS[key])
        throw new Error(`unknown Data Model Mapper endpoint: ${key}`)
    const own = text(config[key])
    if (own)
        return own
    const base = text(config.dmmBaseUrl).replace(/\/+$/, "")
    return base ? base + PATHS[key] : BEFORE[key]
}

module.exports = { endpoint, PATHS }
