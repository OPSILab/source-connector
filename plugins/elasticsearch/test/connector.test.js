// elasticsearchConnector: the documents of Elasticsearch / OpenSearch indices into the "elasticsearch" collection.
// The server is the fake of helpers/fakeSearch.js (the REST API the connector uses); the documents are stored in the
// real test MongoDB.
const { load, config } = require("../../../test/helpers/env")
const db = require("../../../test/helpers/db")
const { startFakeSearch } = require("../../../test/helpers/fakeSearch")
const { test, describe, before, after, beforeEach } = require("node:test")
const assert = require("node:assert/strict")

let es, Es, fake

const docs = async () => (await db.docs(Es)).sort((a, b) => String(a.sourceId).localeCompare(String(b.sourceId), undefined, { numeric: true }))
const entry = (extra = {}) => ({ name: "Events", connection: { url: fake.url, user: "reader", password: "secret" }, index: "events", batchSize: 2, ...extra })
const origin = (index = "events") => `elasticsearch://127.0.0.1:${new URL(fake.url).port}/${index}`

before(async () => {
    await db.setup(__filename)
    es = load("plugins/elasticsearch/connector.js")
    Es = load("utils/collections.js").collectionModel("elasticsearch")
    fake = await startFakeSearch()
})
after(async () => {
    await fake.close()
    await db.teardown()
})
beforeEach(async () => {
    await db.clean()
    fake.requests.length = 0
    for (const name of Object.keys(fake.indices))
        delete fake.indices[name]
})

const T = (day, hour = 10) => `2026-11-${String(day).padStart(2, "0")}T${String(hour).padStart(2, "0")}:00:00Z`

describe("the whole index (no incrementalField)", () => {
    test("every document a copy (scroll), the query of the source; read again: replaced; credentials only in the headers", async () => {
        fake.put("events", [
            { _id: 1, name: "Truffle fair", status: "published", city: "Trento" },
            { _id: 2, name: "Rose festival", status: "published", city: "Plovdiv", source: "their own" },
            { _id: 3, name: "Draft", status: "draft" },
            { _id: 4, name: "Film festival", status: "published", city: "Sarajevo" }
        ])
        await es.pollIndex(entry({ query: { term: { status: "published" } } }))
        const stored = await docs()
        assert.deepEqual(stored.map(d => [d.sourceId, d.name, d.esIndex]), [["1", "Truffle fair", "events"], ["2", "Rose festival", "events"], ["4", "Film festival", "events"]])
        assert.deepEqual([stored[0].source, stored[1].source_original], [origin(), "their own"])
        assert.equal(fake.requests[0].headers.authorization, "Basic " + Buffer.from("reader:secret").toString("base64"))
        assert.equal(fake.requests[0].query.scroll, "2m")
        assert.ok(fake.requests.some(r => r.method == "DELETE" && r.path == "/_search/scroll")) // the scroll closed
        assert.equal(fake.scrolls.size, 0)

        fake.put("events", [{ _id: 2, name: "Rose festival", status: "published", city: "Sofia" }])
        await es.pollIndex(entry({ query: { term: { status: "published" } } }))
        assert.deepEqual((await docs()).map(d => [d.sourceId, d.city]), [["2", "Sofia"]])
    })

    test("a pattern of indices: each document with its index; apiKey", async () => {
        fake.put("logs-2026.11", [{ _id: "a", level: "info" }])
        fake.put("logs-2026.12", [{ _id: "b", level: "error" }])
        fake.put("other", [{ _id: "c" }])
        await es.pollIndex(entry({ index: "logs-*", connection: { url: fake.url, apiKey: "S2V5" }, client: "opensearch" }))
        assert.deepEqual((await docs()).map(d => [d.sourceId, d.esIndex, d.source]), [
            ["a", "logs-2026.11", `opensearch://127.0.0.1:${new URL(fake.url).port}/logs-*`],
            ["b", "logs-2026.12", `opensearch://127.0.0.1:${new URL(fake.url).port}/logs-*`]
        ])
        assert.equal(fake.requests[0].headers.authorization, "ApiKey S2V5")
    })
})

describe("incremental (incrementalField)", () => {
    test("only the new documents; those of the same value never split; a document read again replaces its copy", async () => {
        fake.put("events", [
            { _id: 1, name: "a", "@timestamp": T(1) },
            { _id: 2, name: "b", "@timestamp": T(2) },
            { _id: 3, name: "c", "@timestamp": T(2) },
            { _id: 4, name: "d", "@timestamp": T(2) },
            { _id: 5, name: "e", "@timestamp": T(3) },
            { _id: 6, name: "no date" }
        ])
        const incremental = entry({ incrementalField: "@timestamp" })
        await es.pollIndex(incremental)
        assert.deepEqual((await docs()).map(d => d.sourceId), ["1", "2", "3", "4", "5"])
        const state = await require("mongoose").connection.db.collection("incrementalstate").findOne({ _id: origin() })
        assert.equal(state.searchLastValue, Date.parse(T(3))) // the sort value: epoch milliseconds

        fake.requests.length = 0
        await es.pollIndex(incremental)
        assert.deepEqual(fake.requests[0].body.query.bool.filter[1], { range: { "@timestamp": { gt: Date.parse(T(3)) } } })
        assert.equal((await docs()).length, 5)

        fake.indices.events.find(d => d._id == "2")._source = { name: "b2", "@timestamp": T(4) }
        fake.indices.events.push({ _id: "7", _source: { name: "f", "@timestamp": T(5) } })
        await es.pollIndex(incremental)
        assert.deepEqual((await docs()).map(d => [d.sourceId, d.name]), [["1", "a"], ["2", "b2"], ["3", "c"], ["4", "d"], ["5", "e"], ["7", "f"]])
    })

    test("startValue: the first poll from it", async () => {
        fake.put("events", [{ _id: 1, "@timestamp": T(1) }, { _id: 2, "@timestamp": T(5) }])
        await es.pollIndex(entry({ incrementalField: "@timestamp", startValue: T(3) }))
        assert.deepEqual((await docs()).map(d => d.sourceId), ["2"])
    })
})

describe("configuration", () => {
    test("checkIndex, the source", () => {
        assert.deepEqual(es.checkIndex(entry()), [])
        assert.match(es.checkIndex(entry({ connection: { url: "ftp://x" } })).join(), /connection.url/)
        assert.match(es.checkIndex(entry({ index: "a b" })).join(), /index is needed/)
        assert.match(es.checkIndex(entry({ client: "solr" })).join(), /elasticsearch or opensearch/)
        assert.match(es.checkIndex(entry({ query: [] })).join(), /query must be an object/)
        assert.match(es.checkIndex(entry({ startValue: 1 })).join(), /startValue needs incrementalField/)
        assert.equal(es.originOf(entry({ connection: { url: "https://u:p@es.example.org/" } })), "elasticsearch://es.example.org:443/events")
    })

    test("pollElasticsearch: an index with a bad configuration or a server that fails does not stop the others", async () => {
        fake.put("events", [{ _id: 1, name: "ok" }])
        config.elasticsearchConnectorConfig.indices = [
            entry({ name: "Broken", client: "solr" }),
            entry({ name: "Down", connection: { url: "http://127.0.0.1:1" } }),
            entry({ name: "Bad query", query: { geo_shape: {} } }),
            entry()
        ]
        await es.pollElasticsearch()
        assert.deepEqual((await docs()).map(d => d.name), ["ok"])
    })
})

// A real Elasticsearch / OpenSearch only with ELASTICSEARCH_TEST_URL (e.g. http://127.0.0.1:9201: the elasticsearch
// of docker-compose.test-heavy.yml, npm run test:db:heavy)
describe("a real Elasticsearch (ELASTICSEARCH_TEST_URL)", () => {
    test("an index read whole with a query, then incremental", async t => {
        const url = process.env.ELASTICSEARCH_TEST_URL?.replace(/\/+$/, "")
        if (!url)
            return t.skip("no ELASTICSEARCH_TEST_URL")
        const INDEX = "qes_test_events"
        const call = async (method, path, body) => {
            const ndjson = typeof body == "string"
            const res = await fetch(url + path, { method, headers: { "Content-Type": ndjson ? "application/x-ndjson" : "application/json" }, body: body === undefined ? undefined : ndjson ? body : JSON.stringify(body) })
            if (!res.ok && !(method == "DELETE" && res.status == 404))
                throw new Error(`${method} ${path}: ${res.status} ${await res.text()}`)
            return res.json()
        }
        const bulk = docs => call("POST", "/_bulk?refresh=true", docs.map(([id, source]) => JSON.stringify({ index: { _index: INDEX, _id: id } }) + "\n" + JSON.stringify(source)).join("\n") + "\n")
        await call("DELETE", "/" + INDEX)
        await call("PUT", "/" + INDEX, { mappings: { properties: { "@timestamp": { type: "date" }, status: { type: "keyword" } } } })
        await bulk([["1", { name: "a", status: "published", "@timestamp": T(1) }], ["2", { name: "b", status: "published", "@timestamp": T(2) }], ["3", { name: "c", status: "draft", "@timestamp": T(3) }]])
        try {
            const whole = { name: "Real", connection: { url }, index: INDEX, batchSize: 2, query: { term: { status: "published" } } }
            await es.pollIndex(whole)
            assert.deepEqual((await docs()).map(d => [d.sourceId, d.name, d.esIndex]), [["1", "a", INDEX], ["2", "b", INDEX]])
            await db.clean()
            const incremental = { name: "Real", connection: { url }, index: INDEX, batchSize: 2, incrementalField: "@timestamp" }
            await es.pollIndex(incremental)
            assert.deepEqual((await docs()).map(d => d.sourceId), ["1", "2", "3"])
            await bulk([["4", { name: "d", status: "published", "@timestamp": T(5) }]])
            await es.pollIndex(incremental)
            assert.deepEqual((await docs()).map(d => d.sourceId), ["1", "2", "3", "4"])
        }
        finally {
            await call("DELETE", "/" + INDEX)
        }
    })
})
