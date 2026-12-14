// APIs with a mapID: their answer mapped by the Data Model Mapper before it is stored (inputConnectors/apiConnector.js,
// utils/dataMapper.js). The APIs and the mapper are fakes on a local HTTP server; the records are stored in the real
// test MongoDB + PostgreSQL (helpers/db.js).
const { load, config, stub } = require("./helpers/env")
const db = require("./helpers/db")
const { test, describe, before, after, beforeEach } = require("node:test")
const assert = require("node:assert/strict")
const express = require("express")

const tokens = { current: "dmm-token", asked: [] }
stub("utils/keycloak.js", { updateJWT: async force => { tokens.asked.push(!!force); return force ? "dmm-token" : tokens.current } })
const { loadApiConnector } = require("./helpers/apiConnector")

const HOUR = 1000 * 60 * 60
let pollAPI, Source, server, base
const mapperCalls = []
const mapper = { fail: false }

before(async () => {
    await db.setup(__filename)
    Source = load("utils/collections.js").collectionModel("api")
    pollAPI = await loadApiConnector()
    const app = express()
    app.use(express.json({ limit: "10mb" }))
    // the APIs
    app.get("/stations", (req, res) => res.json([{ code: "S1", label: "Roma Termini", pass: "x" }, { code: "S2", label: "Milano Centrale" }]))
    app.get("/readings", (req, res) => res.json([{ code: "R-" + req.query.start.slice(11, 13), label: "reading" }]))
    const PAGES = [[{ code: "P1", label: "a" }, { code: "P2", label: "b" }], [{ code: "P3", label: "c" }], []]
    app.get("/paged", (req, res) => res.json(PAGES[Number(req.query.offset) / 2] || []))
    app.get("/csv", (req, res) => res.type("text/plain").send("code,label\nC1,first\n"))
    // the mapper: every item to { id, name }, the report at the end (as with mappingReport: true)
    app.post("/api/map/transform", (req, res) => {
        mapperCalls.push({ body: req.body, authorization: req.headers.authorization })
        if (req.headers.authorization != "Bearer dmm-token")
            return res.sendStatus(401)
        if (mapper.fail)
            return res.status(500).send("No map found")
        const data = req.body.sourceData
        const output = Array.isArray(data)
            ? data.map(item => ({ id: "urn:" + item.code, name: item.label, mappedWith: req.body.mapID }))
            : [{ id: "urn:text", name: data }]
        res.set("X-Output-Count", String(output.length)).json([...output, { MAPPING_REPORT: { Processed_objects: output.length } }])
    })
    await new Promise(resolve => { server = app.listen(0, "127.0.0.1", resolve) })
    base = `http://127.0.0.1:${server.address().port}`
})
after(async () => {
    await new Promise(resolve => server.close(resolve))
    await db.teardown()
})
beforeEach(async () => {
    await db.clean()
    await db.query("TRUNCATE status RESTART IDENTITY").catch(() => { })
    mapperCalls.length = 0
    tokens.asked.length = 0
    tokens.current = "dmm-token"
    mapper.fail = false
    config.mapEndpoint = base + "/api/map/transform"
})

const docs = async () => (await db.docs(Source)).sort((a, b) => String(a.sourceId).localeCompare(String(b.sourceId)))

describe("APIs with a mapID", () => {
    test("non incremental: the answer mapped (after the hideFields), the mapped objects stored; without mapID as before", async () => {
        config.hideFieldsSecret = "s3cret"
        config.apiConnectorConfig.apiUrls = [{ name: "Stations", url: `${base}/stations`, mapID: "stations-map", hideFields: ["pass"] }]
        await pollAPI()
        // the id of a record is its sourceId (utils/sourceRecords.makeItem)
        assert.deepEqual((await docs()).map(d => [d.sourceId, d.name, d.mappedWith]), [["urn:S1", "Roma Termini", "stations-map"], ["urn:S2", "Milano Centrale", "stations-map"]])
        const [call] = mapperCalls
        assert.equal(call.authorization, "Bearer dmm-token")
        assert.deepEqual([call.body.mapID, call.body.sourceDataType, call.body.config.mappingReport], ["stations-map", "json", false])
        assert.notEqual(call.body.sourceData[0].pass, "x") // the pseudonym, never the value
        assert.ok(!(await docs()).some(d => d.MAPPING_REPORT))

        await db.clean()
        config.apiConnectorConfig.apiUrls = [{ name: "Stations", url: `${base}/stations` }]
        await pollAPI()
        assert.deepEqual((await docs()).map(d => d.code).sort(), ["S1", "S2"])
        assert.equal(mapperCalls.length, 1)
    })

    test("the mapper fails: nothing stored, the records of the previous poll kept; a refused token asked again once", async () => {
        config.apiConnectorConfig.apiUrls = [{ name: "Stations", url: `${base}/stations`, mapID: "stations-map", upsertRecords: true }]
        await pollAPI()
        assert.equal((await docs()).length, 2)
        mapper.fail = true
        await pollAPI()
        assert.equal((await docs()).length, 2)
        mapper.fail = false
        tokens.current = "expired"
        await pollAPI()
        assert.deepEqual(tokens.asked, [false, false, false, true])
        assert.equal((await docs()).length, 2)
    })

    test("incremental windows: each answer mapped, then the dates of its request added; a window that fails is asked again", async () => {
        const api = {
            name: "Readings", url: `${base}/readings`, mapID: "readings-map", incremental: true,
            incrementalParams: { startDateParam: "start", startDateFormat: "RFC 3339", startDateValue: new Date(Date.now() - 2 * HOUR).toISOString(), endDateParam: "end", endDateFormat: "RFC 3339", maxWindow: HOUR }
        }
        config.apiConnectorConfig.apiUrls = [api]
        mapper.fail = true
        await pollAPI()
        assert.equal((await docs()).length, 0)
        mapper.fail = false
        await pollAPI()
        const stored = await docs()
        assert.ok(stored.length >= 2)
        assert.ok(stored.every(d => d.sourceId.startsWith("urn:R-") && d.mappedWith == "readings-map" && d.start && d.end))
    })

    test("paginated incremental: the pages followed on the answer of the API, each page stored mapped", async () => {
        config.apiConnectorConfig.apiUrls = [{
            name: "Paged", url: `${base}/paged`, mapID: "paged-map", incremental: true,
            pagination: { offsetParam: "offset", limitParam: "limit", limit: 2, condition: response => response.data.length > 0 },
            incrementalParams: { startDateParam: "from", startDateFormat: "YYYY-MM-DD", startDateValue: new Date(Date.now() - 86400000).toISOString().slice(0, 10) }
        }]
        await pollAPI()
        assert.deepEqual((await docs()).map(d => d.sourceId), ["urn:P1", "urn:P2", "urn:P3"])
        assert.equal(mapperCalls.length, 2) // the empty last page is not sent
    })

    test("mapBatchSize: the items sent in batches; mapSourceDataType: a text answer sent as it is", async () => {
        config.apiConnectorConfig.apiUrls = [{ name: "Stations", url: `${base}/stations`, mapID: "m", mapBatchSize: 1 }]
        await pollAPI()
        assert.deepEqual(mapperCalls.map(call => call.body.sourceData.length), [1, 1])
        assert.equal((await docs()).length, 2)

        await db.clean() // the config too
        mapperCalls.length = 0
        config.mapEndpoint = base + "/api/map/transform"
        config.apiConnectorConfig.apiUrls = [{ name: "CSV", url: `${base}/csv`, mapID: "csv-map", mapSourceDataType: "csv" }]
        await pollAPI()
        assert.deepEqual([mapperCalls[0].body.sourceDataType, mapperCalls[0].body.sourceData, mapperCalls[0].body.decodeOptions], ["csv", "code,label\nC1,first\n", { decodeFrom: "csv" }])
        assert.deepEqual((await docs()).map(d => d.sourceId), ["urn:text"])
    })
})
