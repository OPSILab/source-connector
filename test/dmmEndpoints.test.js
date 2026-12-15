// utils/dmmEndpoints.js: the addresses of the Data Model Mapper, its own key, else dmmBaseUrl + the path, else the
// address used before dmmBaseUrl
const { config, resetConfig } = require("./helpers/env")
const { test, beforeEach, after } = require("node:test")
const assert = require("node:assert/strict")
const dmm = require("../utils/dmmEndpoints")

const KEYS = Object.keys(dmm.PATHS)
beforeEach(() => { resetConfig(); for (const key of KEYS) delete config[key] })
after(() => resetConfig())

test("dmmBaseUrl + the path of each API (a final / is not doubled)", () => {
    config.dmmBaseUrl = "http://dmm:5500/"
    assert.deepEqual(KEYS.map(dmm.endpoint), ["http://dmm:5500/api/map/transform", "http://dmm:5500/api/parse", "http://dmm:5500/api/map",
        "http://dmm:5500/api/output?", "http://dmm:5500/api/reportSync", "http://dmm:5500/api/feedback"])
})

test("its own key wins over dmmBaseUrl; an empty one does not", () => {
    config.dmmBaseUrl = "http://dmm:5500"
    config.mapEndpoint = "https://proxy/dmm/transform"
    config.parseEndpoint = " "
    assert.equal(dmm.endpoint("mapEndpoint"), "https://proxy/dmm/transform")
    assert.equal(dmm.endpoint("parseEndpoint"), "http://dmm:5500/api/parse")
})

test("without dmmBaseUrl: as before (localhost for the session APIs and getMap, none for map and parse)", () => {
    delete config.dmmBaseUrl
    assert.equal(dmm.endpoint("getMapEndpoint"), "http://localhost:5500/api/map")
    assert.equal(dmm.endpoint("reportEndpoint"), "http://localhost:5500/api/reportSync")
    assert.equal(dmm.endpoint("mapEndpoint"), undefined)
    assert.equal(dmm.endpoint("parseEndpoint"), undefined)
    assert.throws(() => dmm.endpoint("other"), /unknown/)
})
