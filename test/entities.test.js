// The Orion entities already mapped (collection "entities"): GET /api/entities (count) and DELETE /api/entities
// (emptied, with the management password), on real MongoDB (see helpers/db.js).
const { load, stub, config } = require("./helpers/env")
const db = require("./helpers/db")
const { test, describe, before, after, beforeEach } = require("node:test")
const assert = require("node:assert/strict")
const express = require("express")

// the router requires service.js, which starts the MinIO / Orion connectors, and apiConnector, which starts polling:
// stubbed, with the size of the queue of the Orion notifications set by the tests
let queued = 0
stub("api/services/service.js", { queue: () => queued })
stub("inputConnectors/apiConnector.js", { pollAPI: async () => { } })

let Entity, Source, server, baseUrl

before(async () => {
    await db.setup(__filename)
    Entity = load("api/models/Entity.js")
    Source = load("utils/collections.js").collectionModel("orion")
    const app = express()
    app.use(express.json())
    app.use("/api", load("api/routes/router.js"))
    await new Promise(resolve => { server = app.listen(0, "127.0.0.1", resolve) })
    baseUrl = `http://127.0.0.1:${server.address().port}/api`
})
after(async () => {
    server?.close()
    await db.teardown()
})

beforeEach(async () => {
    await Entity.collection.deleteMany({})
    await Source.collection.deleteMany({})
    queued = 0
    config.managementSecret = "s3cret"
    config.authConfig.disableAuth = true
    await Entity.collection.insertMany([{ entityId: "urn:1", downloadURL: { value: "https://ds/1" } }, { entityId: "urn:2" }])
    await Source.collection.insertOne({ fromUrl: "https://ds/1", value: 1 })
})

const call = (method, secret) => fetch(`${baseUrl}/entities`, { method, headers: secret === undefined ? {} : { "X-Management-Secret": secret } })

describe("entities", () => {
    test("GET: the count, and whether the management password is configured", async () => {
        assert.deepEqual(await (await call("GET")).json(), { count: 2, secretConfigured: true })
        config.managementSecret = ""
        assert.deepEqual(await (await call("GET")).json(), { count: 2, secretConfigured: false })
    })

    test("DELETE with the management password: every entity deleted, the datapoints untouched", async () => {
        const response = await call("DELETE", "s3cret")
        assert.equal(response.status, 200)
        assert.deepEqual(await response.json(), { deleted: 2 })
        assert.equal(await Entity.countDocuments(), 0)
        assert.equal(await Source.countDocuments(), 1)
        assert.deepEqual(await (await call("DELETE", "s3cret")).json(), { deleted: 0 })
    })

    test("refused: wrong or missing password, password not configured (403); notifications in the queue (409)", async () => {
        assert.equal((await call("DELETE")).status, 403)
        assert.equal((await call("DELETE", "wrong")).status, 403)
        config.managementSecret = ""
        assert.equal((await call("DELETE", "")).status, 403)
        config.managementSecret = "s3cret"
        queued = 1
        const busy = await call("DELETE", "s3cret")
        assert.deepEqual([busy.status, (await busy.text()).includes("retry when the queue is empty")], [409, true])
        assert.equal(await Entity.countDocuments(), 2)
    })
})
