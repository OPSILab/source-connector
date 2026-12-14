// Prometheus and Loki read with the generic apiConnector (no connector of their own): the examples of
// docs/source-connector.md#prometheus-and-loki, against small fakes of their HTTP API. On real MongoDB + PostgreSQL
// (see helpers/db.js).
const { load, config } = require("./helpers/env")
const db = require("./helpers/db")
const { test, describe, before, after, beforeEach } = require("node:test")
const assert = require("node:assert/strict")
const express = require("express")
const { loadApiConnector } = require("./helpers/apiConnector")

const HOUR = 1000 * 60 * 60
let pollAPI, Source, server, base
const requests = []

before(async () => {
    await db.setup(__filename)
    Source = load("utils/collections.js").collectionModel("api")
    pollAPI = await loadApiConnector()
    const app = express()
    app.use((req, res, next) => { requests.push({ path: req.path, query: { ...req.query }, authorization: req.headers.authorization, tenant: req.headers["x-scope-orgid"] }); next() })
    // Prometheus: an instant query, and a range one (one series per sensor, a value per step)
    app.get("/api/v1/query", (req, res) => res.json({
        status: "success",
        data: { resultType: "vector", result: [{ metric: { __name__: "up", job: "node", instance: "n1:9100" }, value: [1764583200, "1"] }] }
    }))
    app.get("/api/v1/query_range", (req, res) => {
        const start = Date.parse(req.query.start) / 1000
        res.json({
            status: "success",
            data: {
                resultType: "matrix",
                result: ["S1", "S2"].map(sensor => ({ metric: { __name__: "temperature", sensor }, values: [[start, "21.5"], [start + 60, "21.7"]] }))
            }
        })
    })
    // Loki: the lines of a stream in the window
    app.get("/loki/api/v1/query_range", (req, res) => res.json({
        status: "success",
        data: { resultType: "streams", result: [{ stream: { job: "app", level: "error" }, values: [[String(Date.parse(req.query.start) * 1e6), "payment failed for order 42"]] }] }
    }))
    await new Promise(resolve => { server = app.listen(0, "127.0.0.1", resolve) })
    base = `http://127.0.0.1:${server.address().port}`
})
after(async () => {
    await new Promise(resolve => server.close(resolve))
    await db.teardown()
})
beforeEach(async () => {
    await db.clean()
    requests.length = 0
})

const basic = { Authorization: { type: "basic", alwaysSend: true, credentials: { username: "reader", password: "secret" } } }
const rfc3339 = (from, extra = {}) => ({
    startDateParam: "start", startDateFormat: "RFC 3339", startDateValue: new Date(from).toISOString(),
    endDateParam: "end", endDateFormat: "RFC 3339", maxWindow: HOUR, ...extra
})

describe("Prometheus", () => {
    test("an instant query (in the url: queryParams are for the incremental APIs): one record per poll", async () => {
        config.apiConnectorConfig.apiUrls = [{
            name: "Prometheus up", url: `${base}/api/v1/query?query=${encodeURIComponent("up")}`, headers: basic,
            completeAnswer: response => response.data?.status == "success"
        }]
        await pollAPI()
        assert.equal(requests[0].query.query, "up")
        assert.equal(requests[0].authorization, "Basic " + Buffer.from("reader:secret").toString("base64"))
        const [record] = await db.docs(Source)
        assert.deepEqual(record.data.result[0].metric, { __name__: "up", job: "node", instance: "n1:9100" })
        assert.equal(record.source, `${base}/api/v1/query?query=up`)
    })

    test("a range query, incremental: windows of an hour (start / end RFC 3339, step), one record per window", async () => {
        const from = Date.now() - 3 * HOUR
        config.apiConnectorConfig.apiUrls = [{
            name: "Temperatures", url: `${base}/api/v1/query_range`, queryParams: { query: "avg by (sensor) (temperature)", step: "60s" },
            headers: basic, incremental: true, incrementalParams: rfc3339(from),
            completeAnswer: response => response.data?.status == "success"
        }]
        await pollAPI()
        // up to now in windows of at most an hour, each one from the end of the previous one
        const windows = requests.map(r => [r.query.start, r.query.end])
        assert.ok(windows.length >= 3 && windows.length <= 4)
        assert.equal(windows[0][0], new Date(from).toISOString())
        for (let i = 0; i < windows.length; i++) {
            assert.ok(Date.parse(windows[i][1]) - Date.parse(windows[i][0]) <= HOUR)
            if (i)
                assert.equal(windows[i][0], windows[i - 1][1])
        }
        assert.ok(Date.now() - Date.parse(windows.at(-1)[1]) < 60000)
        assert.ok(requests.every(r => r.query.step == "60s" && r.query.query == "avg by (sensor) (temperature)"))
        const records = await db.docs(Source)
        assert.equal(records.length, windows.length)
        assert.deepEqual(records[0].data.result.map(series => series.metric.sensor), ["S1", "S2"])
        // the dates of the request on each record (incremental APIs)
        assert.ok(records.every(record => record.start && record.end))

        // the next poll: only the time since the last window
        requests.length = 0
        await pollAPI()
        assert.ok(requests.length <= 1)
    })
})

describe("Loki", () => {
    test("the log lines of a query, incremental windows; the lines in the record (searchable)", async () => {
        config.apiConnectorConfig.apiUrls = [{
            name: "App errors", url: `${base}/loki/api/v1/query_range`,
            queryParams: { query: '{job="app"} |= "error"', limit: 5000, direction: "forward" },
            // a tenant of a Loki with several: a plain value, sent as it is next to the basic auth
            headers: { ...basic, "X-Scope-OrgID": "tenant-a" }, incremental: true, incrementalParams: rfc3339(Date.now() - 2 * HOUR, { maxWindow: HOUR / 2 })
        }]
        await pollAPI()
        assert.ok(requests.length >= 4 && requests.length <= 5) // windows of half an hour
        assert.ok(requests.every(r => r.tenant == "tenant-a" && r.authorization == "Basic " + Buffer.from("reader:secret").toString("base64")))
        assert.ok(requests.every(r => r.query.query == '{job="app"} |= "error"' && r.query.limit == "5000"))
        const records = await db.docs(Source)
        assert.equal(records.length, requests.length)
        assert.deepEqual(records[0].data.result[0].stream, { job: "app", level: "error" })
        assert.match(records[0].data.result[0].values[0][1], /payment failed/)
    })
})
