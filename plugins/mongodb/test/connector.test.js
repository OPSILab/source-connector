// mongodbConnector: the documents of another MongoDB into the "mongodb" collection. The "other" MongoDB is a database
// of its own on the test server (helpers/db.js MONGO_URL).
const { load, config } = require("../../../test/helpers/env")
const db = require("../../../test/helpers/db")
const { test, describe, before, after, beforeEach } = require("node:test")
const assert = require("node:assert/strict")

const EXTERNAL_DB = "qes_test_external_mongo"
let mongodb, Mongodb, client, events, connection
const { ObjectId, Decimal128, Binary } = require("mongoose").mongo

const docs = async () => (await db.docs(Mongodb)).sort((a, b) => String(a.sourceId).localeCompare(String(b.sourceId), undefined, { numeric: true }))
const entry = (extra = {}) => ({ name: "Events", connection, database: EXTERNAL_DB, collection: "events", batchSize: 2, ...extra })

before(async () => {
    await db.setup(__filename)
    mongodb = load("plugins/mongodb/connector.js")
    Mongodb = load("utils/collections.js").collectionModel("mongodb")
    const url = new URL(db.MONGO_URL)
    connection = { uri: db.MONGO_URL }
    const { MongoClient } = require("mongoose").mongo
    client = new MongoClient(db.MONGO_URL)
    await client.connect()
    events = client.db(EXTERNAL_DB).collection("events")
    connection.host = url.hostname // only for the expected source
})
after(async () => {
    await client.db(EXTERNAL_DB).dropDatabase().catch(() => { })
    await client.close()
    await db.teardown()
})
beforeEach(async () => {
    await db.clean()
    await events.deleteMany({})
})

const origin = () => `mongodb://${new URL(db.MONGO_URL).host}/${EXTERNAL_DB}/events`
const T = day => new Date(`2026-11-${String(day).padStart(2, "0")}T10:00:00Z`)

describe("the whole collection (no incrementalField)", () => {
    test("every document a copy, its BSON values made plain; its filter; read again: replaced", async () => {
        const ids = [new ObjectId(), new ObjectId(), new ObjectId()]
        await events.insertMany([
            { _id: ids[0], name: "Truffle fair", city: "Trento", status: "published", price: Decimal128.fromString("12.50"), logo: new Binary(Buffer.from("hi")), ref: ids[2], source: "their own" },
            { _id: ids[1], name: "Rose festival", city: "Plovdiv", status: "published", tags: ["festival"], when: T(6) },
            { _id: ids[2], name: "Draft", status: "draft" }
        ])
        await mongodb.pollSource(entry({ filter: { status: { $in: ["published"] } } }))
        const stored = await docs()
        assert.deepEqual(stored.map(d => d.sourceId).sort(), [ids[0].toString(), ids[1].toString()].sort())
        const fair = stored.find(d => d.name == "Truffle fair")
        assert.deepEqual([fair.source, fair.price, fair.logo, fair.ref, fair.source_original, fair._id_original], [origin(), "12.50", "aGk=", ids[2].toString(), "their own", undefined])
        assert.ok(stored.find(d => d.name == "Rose festival").when instanceof Date)

        await events.deleteOne({ _id: ids[0] })
        await events.updateOne({ _id: ids[1] }, { $set: { city: "Sofia" } })
        await mongodb.pollSource(entry({ filter: { status: "published" } }))
        assert.deepEqual((await docs()).map(d => [d.name, d.city]), [["Rose festival", "Sofia"]])
    })

    test("idField: another field as sourceId, the _id kept as _id_original", async () => {
        const id = new ObjectId()
        await events.insertOne({ _id: id, code: "EV-1", name: "Fair" })
        await mongodb.pollSource(entry({ idField: "code" }))
        const [stored] = await docs()
        assert.deepEqual([stored.sourceId, stored._id_original, stored.code], ["EV-1", id.toString(), "EV-1"])
    })
})

describe("incremental (incrementalField)", () => {
    test("only the new documents; the documents of the same value never split; a document read again replaces its copy", async () => {
        await events.insertMany([
            { _id: 1, name: "a", updatedAt: T(1) },
            { _id: 2, name: "b", updatedAt: T(2) },
            { _id: 3, name: "c", updatedAt: T(2) },
            { _id: 4, name: "d", updatedAt: T(2) },
            { _id: 5, name: "e", updatedAt: T(3) },
            { _id: 6, name: "no date" }
        ])
        const incremental = entry({ incrementalField: "updatedAt" })
        await mongodb.pollSource(incremental)
        assert.deepEqual((await docs()).map(d => d.sourceId), [1, 2, 3, 4, 5]) // without the field: not read
        await mongodb.pollSource(incremental)
        assert.equal((await docs()).length, 5)
        await events.updateOne({ _id: 2 }, { $set: { name: "b2", updatedAt: T(4) } })
        await events.insertOne({ _id: 7, name: "f", updatedAt: T(5) })
        await mongodb.pollSource(incremental)
        assert.deepEqual((await docs()).map(d => [d.sourceId, d.name]), [[1, "a"], [2, "b2"], [3, "c"], [4, "d"], [5, "e"], [7, "f"]])
    })

    test("by _id (ObjectId: growing), with startValue", async () => {
        const ids = [1, 2, 3, 4].map(i => new ObjectId(Math.floor(T(i).getTime() / 1000)))
        await events.insertMany(ids.map((_id, i) => ({ _id, n: i })))
        const incremental = entry({ incrementalField: "_id", startValue: ids[1] })
        await mongodb.pollSource(incremental)
        assert.deepEqual((await docs()).map(d => d.n).sort(), [1, 2, 3])
        const later = new ObjectId(Math.floor(T(9).getTime() / 1000))
        await events.insertOne({ _id: later, n: 9 })
        await mongodb.pollSource(incremental)
        assert.deepEqual((await docs()).map(d => d.n).sort(), [1, 2, 3, 9])
    })
})

describe("configuration", () => {
    test("checkSource: connection, database / collection, a reading filter, fields", () => {
        assert.deepEqual(mongodb.checkSource(entry()), [])
        assert.deepEqual(mongodb.checkSource(entry({ connection: { host: "db.example" } })), [])
        assert.match(mongodb.checkSource(entry({ connection: {} })).join(), /connection.uri/)
        assert.match(mongodb.checkSource(entry({ collection: undefined })).join(), /collection is needed/)
        assert.match(mongodb.checkSource(entry({ filter: { $where: "sleep(1000)" } })).join(), /\$where is not allowed/)
        assert.match(mongodb.checkSource(entry({ filter: { a: { $function: {} } } })).join(), /\$function is not allowed/)
        assert.deepEqual(mongodb.checkSource(entry({ filter: { $or: [{ a: { $gte: 1 } }, { b: { $regex: "^x" } }] } })), [])
        assert.match(mongodb.checkSource(entry({ incrementalField: "$updatedAt" })).join(), /incrementalField must be a field/)
        assert.match(mongodb.checkSource(entry({ startValue: 1 })).join(), /startValue needs incrementalField/)
        assert.equal(mongodb.originOf(entry({ connection: { uri: "mongodb://reader:secret@h1:27017,h2/?authSource=admin" } })), `mongodb://h1:27017,h2/${EXTERNAL_DB}/events`)
    })

    test("pollMongodb: a source with a bad configuration or a server that does not answer does not stop the others", async () => {
        await events.insertOne({ _id: 1, name: "ok" })
        config.mongodbConnectorConfig.sources = [
            entry({ name: "Broken", filter: { $where: "1" } }),
            entry({ name: "Down", connection: { uri: "mongodb://127.0.0.1:1/", options: { serverSelectionTimeoutMS: 500 } } }),
            entry()
        ]
        await mongodb.pollMongodb()
        assert.deepEqual((await docs()).map(d => d.name), ["ok"])
    })
})
