// utils/tableSources.js: the tables that are not SQL - Delta Lake and Iceberg on MinIO (a fake minio client on the
// folder test/fixtures/lakehouse/<bucket>, tables written by deltalake and pyiceberg) and Google Sheets (a fake API)
require("./helpers/env")
const { test, describe, after } = require("node:test")
const assert = require("node:assert/strict")
const fs = require("fs")
const path = require("path")
const http = require("http")
const crypto = require("crypto")
const { Readable } = require("stream")
const sqlClients = require("../utils/sqlClients")
const { needs } = require("./helpers/plugins")
const tableSources = require("../utils/tableSources")

const ROOT = path.join(__dirname, "fixtures/lakehouse")
class FakeMinio {
    constructor(options) { this.options = options }
    listObjectsV2(bucket, prefix) {
        const base = path.join(ROOT, bucket)
        const names = []
        const walk = dir => { if (!fs.existsSync(dir)) return; for (const f of fs.readdirSync(dir)) { const p = path.join(dir, f); fs.statSync(p).isDirectory() ? walk(p) : names.push(path.relative(base, p).split(path.sep).join("/")) } }
        walk(base)
        return Readable.from(names.filter(n => n.startsWith(prefix)).map(name => ({ name })))
    }
    async getObject(bucket, key) { return fs.createReadStream(path.join(ROOT, bucket, key)) }
}
sqlClients.setDriver("minio", { Client: FakeMinio })
after(() => sqlClients.setDriver("minio"))

const connection = { host: "minio", port: 9000, user: "key", password: "secret", database: "lake" }
async function all(client, entry, size = 2) {
    const session = await sqlClients.open(client, entry.connection)
    const pages = []
    for await (const page of session.pages(entry, size))
        pages.push(page)
    return pages
}

describe("Delta Lake", needs("deltalake"), () => {
    test("the files of the current version (checkpoint, then the commits after it), with the partition values, page by page", async () => {
        const pages = await all("deltalake", { client: "deltalake", connection, table: "/delta/events/" })
        assert.deepEqual(pages.map(p => p.length), [2, 2])
        const rows = pages.flat().sort((a, b) => a.id - b.id)
        assert.deepEqual(rows.map(r => [r.id, r.city, r.value]), [[1, "Rome", 1.5], [3, "Rome", 3.5], [4, "Turin", 4.5], [5, "Milan", 5.5]])
        assert.ok(rows[0].when instanceof Date)
    })
    test("not a Delta table: a clear error", async () => {
        await assert.rejects(all("deltalake", { client: "deltalake", connection, table: "warehouse/db/sensors" }), /no _delta_log/)
    })
})

describe("Iceberg", needs("iceberg"), () => {
    test("the data files of the current snapshot (after an overwrite and an append)", async () => {
        const rows = (await all("iceberg", { client: "iceberg", connection, table: "warehouse/db/sensors" }, 10)).flat()
        assert.deepEqual(rows.map(r => [r.id, r.name, r.reading]).sort((a, b) => a[0] - b[0]), [[10, "x", 1.0], [11, "y", 1.1], [12, "z", 1.2]])
    })
    test("the manifests are Avro: the records of a manifest list", async () => {
        const dir = path.join(ROOT, "lake/warehouse/db/sensors/metadata")
        const list = fs.readdirSync(dir).find(f => f.startsWith("snap-"))
        const records = await tableSources.avroRecords(fs.readFileSync(path.join(dir, list)))
        assert.ok(records.length >= 1)
        assert.match(records[0].manifest_path, /-m0\.avro$/)
    })
})

describe("Hive (no metastore)", needs("hive"), () => {
    test("the Parquet files of the key=value folders, with the partition values; _SUCCESS and .crc left out; the default partition null", async () => {
        const rows = (await all("hive", { client: "hive", connection, table: "hive/sales" }, 100)).flat()
        assert.deepEqual(rows.map(r => [r.id, r.value, r.year, r.city]).sort((a, b) => a[0] - b[0]),
            [[1, 1.5, "2025", "Rome"], [2, 2.5, "2025", "Milan"], [3, 3.5, "2026", "Rome"], [4, 4.5, "2026", "Rome"], [5, 5.5, "2026", null]])
    })
    test("a folder without Parquet files: an error", async () => {
        await assert.rejects(all("hive", { client: "hive", connection, table: "hudi/trips/.hoodie" }), /no (data|Parquet) files/)
    })
})

describe("Hudi", needs("hudi"), () => {
    test("copy-on-write, table version 6 (JSON timeline): the latest committed base file of each group; a failed write and a replaced group left out", async () => {
        // the same rows as hudi-rs reads from this table: (1, a), (2, b2), (3, c), (4, d)
        const rows = (await all("hudi", { client: "hudi", connection, table: "hudi/trips" }, 100)).flat()
        assert.deepEqual(rows.map(r => [r.id, r.name, r.city]).sort((a, b) => a[0] - b[0]), [[1, "a", "rome"], [2, "b2", "rome"], [3, "c", "milan"], [4, "d", "milan"]])
        assert.ok(rows.every(r => typeof r._hoodie_commit_time == "string"))
    })
    test("table version 9 written by hudi-rs (timeline in .hoodie/timeline, Avro metadata): append then upsert", async () => {
        const rows = (await all("hudi", { client: "hudi", connection, table: "hudi/orders" }, 100)).flat()
        assert.deepEqual(rows.map(r => [r.id, r.region, r.amount]).sort((a, b) => a[0] - b[0]), [[1, "north", 10], [2, "south", 25], [3, "north", 30], [4, "south", 40]])
    })
    test("not a Hudi table: a clear error", async () => {
        await assert.rejects(all("hudi", { client: "hudi", connection, table: "hive/sales" }), /no \.hoodie\/hoodie\.properties/)
    })
})

describe("Google Sheets", needs("googlesheets"), () => {
    let server, base, requests = []
    const { publicKey, privateKey } = crypto.generateKeyPairSync("rsa", { modulusLength: 2048, publicKeyEncoding: { type: "spki", format: "pem" }, privateKeyEncoding: { type: "pkcs8", format: "pem" } })
    test("start a fake Sheets API", async () => {
        server = http.createServer((req, res) => {
            requests.push(req.url)
            let body = ""
            req.on("data", c => body += c)
            req.on("end", () => {
                res.setHeader("Content-Type", "application/json")
                if (req.url == "/token") {
                    const assertion = new URLSearchParams(body).get("assertion")
                    const [h, c, s] = assertion.split(".")
                    const ok = crypto.createVerify("RSA-SHA256").update(h + "." + c).verify(publicKey, Buffer.from(s.replace(/-/g, "+").replace(/_/g, "/"), "base64"))
                    return res.end(JSON.stringify(ok ? { access_token: "tok" } : {}))
                }
                if (!req.url.includes("key=k1") && req.headers.authorization != "Bearer tok")
                    return res.writeHead(403).end("{}")
                res.end(JSON.stringify({ values: [["City", "", "City", "Pop"], ["Rome", "x", "IT", 2800000], [], ["Milan", "", "", 1400000, "extra"]] }))
            })
        })
        await new Promise(r => server.listen(0, "127.0.0.1", r))
        base = `http://127.0.0.1:${server.address().port}`
    })
    after(() => server?.close())
    test("the first row the names (empty: the letter, twice: _2), empty rows and cells left out; an API key", async () => {
        const rows = (await all("googlesheets", { client: "googlesheets", connection: { host: base, database: "sheet1", apiKey: "k1" }, table: "Data!A1:F" }, 100)).flat()
        assert.deepEqual(rows, [{ City: "Rome", B: "x", City_2: "IT", Pop: 2800000 }, { City: "Milan", Pop: 1400000, E: "extra" }])
        assert.match(requests.pop(), /^\/v4\/spreadsheets\/sheet1\/values\/Data!A1%3AF\?.*key=k1/)
    })
    test("a service account: a signed JWT for the token", async () => {
        const rows = (await all("googlesheets", { client: "googlesheets", connection: { host: base, database: "s", options: { credentials: { client_email: "a@b", private_key: privateKey }, tokenUrl: base + "/token" } }, table: "Sheet1" })).flat()
        assert.equal(rows.length, 2)
    })
    test("readRows: at most max rows", async () => {
        const session = await sqlClients.open("googlesheets", { host: base, database: "s", apiKey: "k1" })
        assert.deepEqual(await tableSources.readRows(session, { table: "Sheet1" }, 1), { rows: [{ City: "Rome", B: "x", City_2: "IT", Pop: 2800000 }], truncated: true })
    })
})

test("checkTable: the not SQL tables need a table, no query, no incremental column", needs("googlesheets", "deltalake", "iceberg"), () => {
    assert.equal(sqlClients.originOf({ client: "googlesheets", connection: { database: "1AbC" }, table: "Sheet1" }), "googlesheets:///1AbC/Sheet1")
    assert.deepEqual(sqlClients.checkTable({ client: "googlesheets", connection: { database: "x" }, table: "Sheet1" }), [])
    assert.deepEqual(sqlClients.checkTable({ client: "deltalake", connection: { host: "m", database: "b" }, table: "t", incrementalColumn: "x" }), ["deltalake: no incrementalColumn, the whole table is read at every poll"])
    assert.match(sqlClients.checkTable({ client: "iceberg", connection: { host: "m" }, query: "SELECT 1" }).join(";"), /connection.database is needed.*table is needed.*no query/)
})
