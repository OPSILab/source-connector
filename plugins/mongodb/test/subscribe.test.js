// mongodbConnector with subscribe: the changes of a collection followed with change streams. They need a replica set:
// MONGO_RS_TEST_URL (default mongodb://127.0.0.1:27020/?directConnection=true, the mongo-rs service of
// docker-compose.test.yml); without it these tests are skipped. The copies are stored in the usual test MongoDB.
const { load, config, resetConfig } = require("../../../test/helpers/env")
const db = require("../../../test/helpers/db")
const { test, describe, before, after, beforeEach, afterEach } = require("node:test")
const assert = require("node:assert/strict")
const { MongoClient, ObjectId } = require("mongoose").mongo

const RS_URL = process.env.MONGO_RS_TEST_URL || "mongodb://127.0.0.1:27020/?directConnection=true"
const SOURCE_DB = "qes_test_subscribe"
let mongodb, Mongodb, State, client, events, available = false

const docs = async () => (await db.docs(Mongodb)).sort((a, b) => String(a.name).localeCompare(String(b.name)))
const entry = (extra = {}) => ({ name: "Events", connection: { uri: RS_URL }, database: SOURCE_DB, collection: "events", subscribe: true, batchSize: 50, ...extra })
const origin = () => `mongodb://${new URL(RS_URL).host}/${SOURCE_DB}/events`

// until check() is true (the changes arrive a moment later)
async function eventually(check, timeout = 10000) {
    const end = Date.now() + timeout
    for (; ;) {
        let last
        try {
            if (await check())
                return
        }
        catch (error) {
            last = error
        }
        if (Date.now() > end)
            throw last || new Error("not reached in time")
        await new Promise(resolve => setTimeout(resolve, 50))
    }
}
const names = async () => (await docs()).map(d => d.name)

before(async () => {
    await db.setup(__filename)
    mongodb = load("plugins/mongodb/connector.js")
    Mongodb = load("utils/collections.js").collectionModel("mongodb")
    State = load("api/models/IncrementalState.js")
    client = new MongoClient(RS_URL, { serverSelectionTimeoutMS: 3000 })
    try {
        await client.connect()
        // a replica set just started (the CI): initiated by the healthcheck of mongo-rs, it becomes primary a few
        // seconds later; writing before that fails with "not primary"
        const end = Date.now() + 30000
        for (; ;) {
            const hello = await client.db("admin").command({ hello: 1 })
            available = !!hello.setName && !!hello.isWritablePrimary
            if (available || Date.now() > end)
                break
            await new Promise(resolve => setTimeout(resolve, 500))
        }
    }
    catch { }
    events = client.db(SOURCE_DB).collection("events")
})
after(async () => {
    await mongodb.stop()
    if (available)
        await client.db(SOURCE_DB).dropDatabase().catch(() => { })
    await client.close().catch(() => { })
    await db.teardown()
})
beforeEach(async () => {
    await db.clean()
    if (available)
        await client.db(SOURCE_DB).dropDatabase()
})
afterEach(async () => {
    await mongodb.stop()
    resetConfig()
})
// true when skipped (t.skip only marks the test: the caller returns)
const skip = t => !available && (t.skip("no replica set for the tests (MONGO_RS_TEST_URL, or npm run test:db)"), true)

describe("subscribe (change streams)", () => {
    test("read first, then insert / update / replace / delete as they happen; the resume token kept", async t => {
        if (skip(t)) return
        const fair = new ObjectId()
        await events.insertMany([{ _id: fair, name: "Fair", city: "Trento" }, { name: "Festival", city: "Plovdiv" }])
        await mongodb.subscribeSources([entry()])
        await eventually(async () => (await names()).join() == "Fair,Festival")
        await events.insertOne({ name: "Market", city: "Rome" })
        await events.updateOne({ _id: fair }, { $set: { city: "Bolzano" } })
        await events.deleteOne({ name: "Festival" })
        await events.replaceOne({ name: "Market" }, { name: "Market", city: "Milan" })
        await eventually(async () => JSON.stringify((await docs()).map(d => [d.name, d.city])) == JSON.stringify([["Fair", "Bolzano"], ["Market", "Milan"]]))
        const stored = (await docs())[0]
        assert.deepEqual([stored.sourceId, stored.source], [fair.toString(), origin()])
        await eventually(async () => !!(await State.collection.findOne({ _id: origin() }))?.mongoResumeToken)
    })

    test("a restart goes on from the token: the changes while stopped applied, nothing read twice", async t => {
        if (skip(t)) return
        await events.insertMany([{ name: "A" }, { name: "B" }])
        await mongodb.subscribeSources([entry()])
        await eventually(async () => (await names()).join() == "A,B")
        await events.insertOne({ name: "C" })
        await eventually(async () => (await names()).join() == "A,B,C")
        await eventually(async () => !!(await State.collection.findOne({ _id: origin() }))?.mongoResumeToken)
        await mongodb.stop()
        await events.deleteOne({ name: "A" })
        await events.insertOne({ name: "D" })
        await mongodb.subscribeSources([entry()])
        await eventually(async () => (await names()).join() == "B,C,D")
        assert.equal((await docs()).length, 3)
    })

    test("a filter: a document that no longer matches removed; dropped: everything removed, read again", async t => {
        if (skip(t)) return
        await events.insertMany([{ name: "A", status: "published" }, { name: "B", status: "draft" }])
        await mongodb.subscribeSources([entry({ filter: { status: "published" } })])
        await eventually(async () => (await names()).join() == "A")
        await events.updateOne({ name: "B" }, { $set: { status: "published" } })
        await events.updateOne({ name: "A" }, { $set: { status: "draft" } })
        await eventually(async () => (await names()).join() == "B")
        await events.drop()
        await eventually(async () => (await names()).length == 0)
        await events.insertOne({ name: "New", status: "published" })
        await eventually(async () => (await names()).join() == "New")
    })

    test("a token MongoDB cannot resume from: everything read again; incrementalField for the first reading", async t => {
        if (skip(t)) return
        config.mongodbConnectorConfig.retryInterval = 50
        await events.insertMany([{ name: "Old", at: 1 }, { name: "Recent", at: 5 }])
        await State.collection.insertOne({ _id: origin(), mongoResumeToken: { _data: "00" } })
        await mongodb.subscribeSources([entry({ incrementalField: "at", startValue: 3 })])
        await eventually(async () => (await names()).join() == "Recent")
        await events.insertOne({ name: "Later", at: 2 }) // followed: every change, whatever its at
        await eventually(async () => (await names()).join() == "Later,Recent")
    })

    test("checks: subscribe true / false, idField _id only; the polls leave the followed sources out", async () => {
        assert.deepEqual(mongodb.checkSource(entry({ subscribe: "yes" })), ["subscribe must be true or false"])
        assert.deepEqual(mongodb.checkSource(entry({ idField: "code" })), ["subscribe needs idField _id (a delete says only the _id)"])
        assert.deepEqual(mongodb.checkSource(entry({ idField: "_id" })), [])
        let polled = 0
        mongodb.setClientFactory(() => { polled++; throw new Error("not to be polled") })
        await mongodb.pollMongodb([entry()])
        mongodb.setClientFactory()
        assert.equal(polled, 0)
    })
})
