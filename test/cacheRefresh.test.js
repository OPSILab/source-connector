// The cache of the Query-Engine made again after the datapoints of a dataset have been written (utils/cacheRefresh.js),
// against a fake Query-Engine; and the surveys of the datapoints written (utils/datapoints.js surveysOf).
const { load, config, resetConfig } = require("./helpers/env")
const { test, describe, before, after, beforeEach } = require("node:test")
const assert = require("node:assert/strict")
const http = require("http")

let qe, qeUrl, received, answer
before(async () => {
    qe = http.createServer((req, res) => {
        let body = ""
        req.on("data", chunk => body += chunk).on("end", () => {
            received.push({ method: req.method, url: req.url, secret: req.headers["x-management-secret"], body: JSON.parse(body || "{}") })
            res.writeHead(answer.status, { "Content-Type": "application/json" })
            res.end(JSON.stringify(answer.body))
        })
    })
    await new Promise(resolve => qe.listen(0, "127.0.0.1", resolve))
    qeUrl = `http://127.0.0.1:${qe.address().port}/api`
})
after(() => qe.close())
beforeEach(() => {
    resetConfig()
    received = []
    answer = { status: 202, body: { surveys: ["NAMA_10R3GDP"], queries: 2 } }
    config.managementSecret = "s3cret"
    config.cacheRefresh = { queryEngineUrl: qeUrl + "/" }
})

const { refreshQueryEngineCache } = load("utils/cacheRefresh.js")

describe("refreshQueryEngineCache", () => {
    test("POST <queryEngineUrl>/cache/refresh { surveys } with the management password; the answer returned", async () => {
        assert.deepEqual(await refreshQueryEngineCache(["NAMA_10R3GDP", "nama_10r3gdp", "NAMA_10R3GDP", 3]), { surveys: ["NAMA_10R3GDP"], queries: 2 })
        assert.deepEqual(received, [{ method: "POST", url: "/api/cache/refresh", secret: "s3cret", body: { surveys: ["NAMA_10R3GDP", "nama_10r3gdp"] } }])
    })

    test("off without queryEngineUrl or managementSecret, or without surveys: nothing sent", async () => {
        assert.equal(await refreshQueryEngineCache([]), null)
        config.managementSecret = ""
        assert.equal(await refreshQueryEngineCache(["NAMA_10R3GDP"]), null)
        config.managementSecret = "s3cret"
        delete config.cacheRefresh
        assert.equal(await refreshQueryEngineCache(["NAMA_10R3GDP"]), null)
        assert.deepEqual(received, [])
    })

    test("refused or unreachable: null, never thrown", async () => {
        answer = { status: 403, body: "Wrong or missing management password" }
        assert.equal(await refreshQueryEngineCache(["NAMA_10R3GDP"]), null)
        config.cacheRefresh = { queryEngineUrl: "http://127.0.0.1:1/api", timeout: 2000 }
        assert.equal(await refreshQueryEngineCache(["NAMA_10R3GDP"]), null)
    })
})

describe("surveysOf", () => {
    test("the surveys as they can be stored (as written, uppercase, without dots)", () => {
        const { surveysOf } = load("utils/datapoints.js")
        assert.deepEqual(surveysOf([{ survey: "nama.10r" }, { survey: "NAMA.10R" }, { survey: "DEMO" }, {}, null]), ["nama.10r", "NAMA.10R", "NAMA10R", "DEMO"])
    })
})
