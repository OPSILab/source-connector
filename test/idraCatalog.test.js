// The dataset of an Orion distribution according to Idra (utils/idraCatalog.js), against a fake Idra serving
// test/fixtures/idra/catalogue.json: the first page of a real search (20 datasets in 20 nodes), trimmed (Eurostat:
// 5 distributions per dataset, SDMX-CSV, HTML, SDMX 2.1 data, SDMX 2.1 metadata (dataflow), TSV; 5 datasets with every
// distribution twice, same url; 3 datasets with the formats as uris and the HTML without downloadURL).
// Then the notifications (api/services/service.js) with orion.idra.enabled, against a fake Data Model Mapper: the first
// distribution of a dataset mapped successfully is the one kept, the others are skipped.
const { stub, load, config, resetConfig } = require("./helpers/env")
const { test, describe, before, after, beforeEach } = require("node:test")
const assert = require("node:assert/strict")
const http = require("http")

const CATALOGUE = require("./fixtures/idra/catalogue.json")

const listen = server => new Promise(resolve => server.listen(0, "127.0.0.1", () => resolve(`http://127.0.0.1:${server.address().port}`)))
const send = (res, status, data) => {
    res.writeHead(status, { "Content-Type": "application/json" })
    res.end(JSON.stringify(data))
}
const readBody = req => new Promise(resolve => {
    let body = ""
    req.on("data", chunk => body += chunk).on("end", () => resolve(body ? JSON.parse(body) : undefined))
})

// ---- Idra ----
let idra, idraUrl, requests, catalogue, failing
before(async () => {
    idra = http.createServer(async (req, res) => {
        const request = { method: req.method, url: req.url, authorization: req.headers.authorization, body: await readBody(req) }
        requests.push(request)
        if (failing)
            return send(res, 500, { error: "Idra down" })
        if (req.method == "GET" && req.url == "/Idra/api/v1/client/cataloguesInfo")
            return send(res, 200, catalogue.nodes)
        if (req.method == "POST" && req.url == "/Idra/api/v1/client/search") {
            const { rows, start, nodes } = request.body
            const results = catalogue.results.filter(dataset => nodes.includes(dataset.nodeID))
            return send(res, 200, { count: results.length, results: results.slice(start, start + rows), facets: [] })
        }
        send(res, 404, { error: "not found" })
    })
    idraUrl = (await listen(idra)) + "/Idra/api/v1"
})
after(() => idra.close())

const idraCatalog = load("utils/idraCatalog.js")

function setIdra(settings = {}) {
    config.orion.idra = { enabled: true, baseUrl: idraUrl + "/", pageSize: 7, ...settings }
}

beforeEach(() => {
    resetConfig()
    idraCatalog.reset()
    requests = []
    catalogue = structuredClone(CATALOGUE)
    failing = false
    setIdra()
})

const EUROSTAT = "https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/"
const urls = code => ({
    metadata: `${EUROSTAT}dataflow/ESTAT/${code}?references=descendants&detail=referencepartial&format=sdmx_2.1_generic&compressed=true`,
    data: `${EUROSTAT}data/${code}?format=sdmx_2.1_structured&compressed=true`,
    csv: `${EUROSTAT}data/${code}?format=SDMX-CSV&compressed=true`,
    tsv: `${EUROSTAT}data/${code}?format=tsv&compressed=true`,
    html: `https://ec.europa.eu/eurostat/databrowser/view/${code}/default/table`
})
const urlsOf = code => Object.values(urls(code)).sort()
const mirror = url => url.replace("https://ec.europa.eu/eurostat/", "https://mirror.example.org/eurostat/")
// tran_r_rapa harvested from another node too, with its urls on another host
function addMirror() {
    const copy = structuredClone(catalogue.results.find(dataset => dataset.identifier == "tran_r_rapa"))
    Object.assign(copy, { nodeID: "82", id: "tran-r-rapa-82" })
    for (const item of copy.distributions)
        for (const key of ["accessURL", "downloadURL"])
            if (item[key])
                item[key] = mirror(item[key])
    catalogue.results.push(copy)
}
const searches = () => requests.filter(request => request.url.endsWith("/client/search"))

describe("the fixture", () => {
    test("20 datasets, 5 distributions each (10 in 5 datasets: every url twice), 20 nodes", () => {
        assert.equal(CATALOGUE.results.length, 20)
        assert.equal(CATALOGUE.nodes.length, 20)
        const twice = CATALOGUE.results.filter(dataset => dataset.distributions.length == 10)
        assert.deepEqual(twice.map(dataset => dataset.identifier).sort(), ["ef_lus_allcrops", "isoc_r_gov_i", "isoc_r_iuse_i", "nama_10r_3gdp", "pat_ep_tot"])
        for (const dataset of twice)
            assert.equal(new Set(dataset.distributions.map(item => item.downloadURL || item.accessURL)).size, 5)
        const uris = CATALOGUE.results.filter(dataset => dataset.distributions.some(item => item.format.startsWith("http")))
        assert.deepEqual(uris.map(dataset => dataset.identifier).sort(), ["demo_r_pjanaggr3", "demo_r_pjangrp3", "tran_r_elvehst"])
    })
})

describe("datasetOf", () => {
    test("each of the 5 distributions of a dataset gives the dataset and the urls of all 5", async () => {
        for (const url of Object.values(urls("rd_e_gerdreg"))) {
            const { dataset, urls: all } = await idraCatalog.datasetOf(url)
            assert.equal(dataset, "rd_e_gerdreg")
            assert.deepEqual(all.sort(), urlsOf("rd_e_gerdreg"))
        }
    })

    test("the whole catalogue read once, page by page (pageSize 7: 3 pages), on every node", async () => {
        for (const dataset of CATALOGUE.results)
            assert.equal((await idraCatalog.datasetOf(urls(dataset.identifier).data)).dataset, dataset.identifier)
        assert.equal(requests.length, 4)
        assert.deepEqual(requests[0], { method: "GET", url: "/Idra/api/v1/client/cataloguesInfo", authorization: undefined, body: undefined })
        assert.deepEqual(searches().map(request => [request.body.start, request.body.rows]), [[0, 7], [7, 7], [14, 7]])
        assert.deepEqual(searches()[0].body.nodes, CATALOGUE.nodes.map(node => node.id))
        assert.deepEqual(searches()[0].body.filters, [{ field: "ALL", value: "" }])
    })

    test("every url twice in Idra (pat_ep_tot), formats as uris and HTML without downloadURL (tran_r_elvehst)", async () => {
        for (const code of ["pat_ep_tot", "tran_r_elvehst"]) {
            const { dataset, urls: all } = await idraCatalog.datasetOf(urls(code).html)
            assert.equal(dataset, code)
            assert.deepEqual(all.sort(), urlsOf(code))
        }
    })

    test("the same dataset in two nodes, with other urls: one dataset, the urls of both", async () => {
        addMirror()
        const { dataset, urls: all } = await idraCatalog.datasetOf(mirror(urls("tran_r_rapa").data))
        assert.equal(dataset, "tran_r_rapa")
        assert.deepEqual(all.sort(), [...urlsOf("tran_r_rapa"), ...urlsOf("tran_r_rapa").map(mirror)].sort())
    })

    test("an url unknown to Idra: the catalogue read again (at most every retryAfter), then not decided", async () => {
        const unknown = urls("demo_r_gind3").data
        assert.deepEqual(await idraCatalog.datasetOf(unknown), { unknown: "url not in the Idra catalogue" })
        assert.equal(requests.length, 4) // just read: not again
        config.orion.idra.retryAfter = 1
        await new Promise(resolve => setTimeout(resolve, 5))
        const harvested = structuredClone(catalogue.results[0])
        Object.assign(harvested, { identifier: "demo_r_gind3", id: "demo-r-gind3-108" })
        for (const item of harvested.distributions)
            for (const key of ["accessURL", "downloadURL"])
                item[key] = item[key].replaceAll("rd_e_gerdreg", "demo_r_gind3")
        catalogue.results.push(harvested)
        assert.equal((await idraCatalog.datasetOf(unknown)).dataset, "demo_r_gind3")
        assert.equal(requests.length, 8)
    })

    test("kept for cacheTtl, then read again", async () => {
        await idraCatalog.datasetOf(urls("rd_e_gerdreg").data)
        await idraCatalog.datasetOf(urls("tran_r_rapa").metadata)
        assert.equal(requests.length, 4)
        Object.assign(config.orion.idra, { cacheTtl: 1, retryAfter: 1 })
        await new Promise(resolve => setTimeout(resolve, 5))
        await idraCatalog.datasetOf(urls("rd_e_gerdreg").data)
        assert.equal(requests.length, 8)
    })

    test("Idra down: not decided, never thrown; the previous catalogue kept when there is one", async () => {
        failing = true
        assert.deepEqual(await idraCatalog.datasetOf(urls("rd_e_gerdreg").data), { unknown: "the Idra catalogue could not be read" })
        assert.deepEqual(await idraCatalog.datasetOf(urls("rd_e_gerdreg").data), { unknown: "the Idra catalogue could not be read" })
        assert.equal(requests.length, 1) // not again before retryAfter
        failing = false
        idraCatalog.reset()
        assert.equal((await idraCatalog.datasetOf(urls("rd_e_gerdreg").data)).dataset, "rd_e_gerdreg")
        failing = true
        Object.assign(config.orion.idra, { cacheTtl: 1, retryAfter: 1 })
        await new Promise(resolve => setTimeout(resolve, 5))
        assert.equal((await idraCatalog.datasetOf(urls("rd_e_gerdreg").data)).dataset, "rd_e_gerdreg")
    })

    test("disabled, or without baseUrl: nothing asked", async () => {
        config.orion.idra.enabled = false
        assert.deepEqual(await idraCatalog.datasetOf(urls("rd_e_gerdreg").data), { unknown: "disabled" })
        setIdra({ baseUrl: "" })
        assert.equal(idraCatalog.isEnabled(), false)
        delete config.orion.idra
        assert.equal(idraCatalog.isEnabled(), false)
        assert.deepEqual(requests, [])
    })

    test("headers (a token) sent to Idra; baseUrl up to /client accepted", async () => {
        setIdra({ baseUrl: idraUrl + "/client", headers: { Authorization: "Bearer test-token" } })
        await idraCatalog.datasetOf(urls("rd_e_gerdreg").data)
        assert.ok(requests.length == 4 && requests.every(request => request.authorization == "Bearer test-token"))
    })
})

describe("notifications with orion.idra.enabled: the first distribution of a dataset mapped successfully is kept", () => {
    // ---- the Data Model Mapper: no map (parse); a session with one part of datapoints for the data, an empty one
    // (completed, no datapoints) for the metadata ----
    let mapper, mapperUrl, sessions, parsed
    // ---- the entities collection: findOne by entityId, by "downloadURL.value" / "downloadURL", $or and $in ----
    let entities
    const valueAt = (doc, path) => path.split(".").reduce((value, key) => value?.[key], doc)
    const matches = (doc, filter) => Object.entries(filter).every(([path, value]) => path == "$or" ? value.some(item => matches(doc, item)) :
        value && typeof value == "object" && "$in" in value ? value.$in.includes(valueAt(doc, path)) : valueAt(doc, path) === value)
    const written = {}
    let service

    before(async () => {
        mapper = http.createServer(async (req, res) => {
            const url = new URL(req.url, "http://localhost")
            const body = await readBody(req)
            if (url.pathname == "/api/map")
                return send(res, 404, { message: "no map" })
            if (url.pathname == "/api/parse") {
                const id = "session-" + Object.keys(sessions).length
                parsed.push(body.sourceDataURL)
                sessions[id] = body.sourceDataURL.includes("/dataflow/") ? [] : [[{ _id: 1, survey: "S1", dimensions: { geo: "IT" }, value: 7 }]]
                return send(res, 200, { id })
            }
            const parts = sessions[url.searchParams.get("id")]
            if (url.pathname == "/api/output")
                return send(res, 200, parts[Number(url.searchParams.get("index"))] || [])
            if (url.pathname == "/api/feedback")
                return send(res, 200, "OK")
            if (url.pathname == "/api/reportSync")
                return send(res, 200, { completed: true, status: "done", parts: parts.length })
            send(res, 404, {})
        })
        mapperUrl = (await listen(mapper)) + "/api"
        stub("api/models/Entity.js", {
            findOne: async filter => structuredClone(entities.find(doc => matches(doc, filter)) || null),
            findOneAndUpdate: async () => { },
            insertMany: async docs => { entities.push(...structuredClone(docs)) }
        })
        stub("api/models/Dimensions.js", { findOne: async () => null, findOneAndUpdate: async () => { } })
        stub("utils/keycloak.js", { updateJWT: async () => "test-token" })
        stub("utils/datapoints.js", {
            upsertDatapoints: async () => { throw new Error("upsertDatapoints not expected (a mapID is given)") },
            openDatapointsWriter: async url => ({
                add: async rows => { written[url] = [...(written[url] || []), ...rows] },
                close: async () => { },
                surveys: () => ["S1"]
            })
        })
        stub("utils/cacheRefresh.js", { refreshQueryEngineCache: async () => { } })
        stub("utils/sourceRecords.js", { replaceRecords: async () => { throw new Error("replaceRecords not expected") } })
        stub("inputConnectors/minioConnector.js", {})
        stub("inputConnectors/orionConnector.js", {})
        config.orion.attrWithUrl = "downloadURL" // read by service.js when it is loaded
        service = load("api/services/service.js")
        await new Promise(resolve => setImmediate(resolve)) // the Keycloak token of service.js
    })
    after(() => mapper.close())

    beforeEach(() => {
        Object.assign(config, {
            getMapEndpoint: mapperUrl + "/map", mapEndpoint: mapperUrl + "/map/transform", parseEndpoint: mapperUrl + "/parse",
            sessionEndpoint: mapperUrl + "/output?", reportEndpoint: mapperUrl + "/reportSync", feedbackEndpoint: mapperUrl + "/feedback"
        })
        config.orion.attrWithUrl = "downloadURL"
        config.orion.skippingParams = {} // not needed with Idra
        entities = []
        sessions = {}
        parsed = []
        for (const key of Object.keys(written))
            delete written[key]
    })

    // The Orion entities of a dataset as Idra puts them there: the five distributions (metadata first), formats in
    // short form; `copy`: the second copy Idra makes of some of them (another id, the same url)
    const FORMATS = { data: "XML", metadata: "XML", csv: "CSV", tsv: "TSV", html: "HTML" }
    const orionEntities = (code, copy = "") => Object.entries(urls(code)).map(([kind, url]) => ({
        id: `urn:ngsi-ld:DistributionDCAT-AP:id:${code}-${kind}${copy}`,
        type: "DistributionDCAT-AP",
        downloadURL: { type: "Property", value: url },
        accessUrl: { type: "Property", value: url },
        format: { type: "Property", value: FORMATS[kind] },
        byteSize: { type: "Property", value: "1000" },
        checksum: { type: "Property", value: "" }
    }))
    const dataEntity = (code, copy) => orionEntities(code, copy)[1]
    const notify = entities => service.notifyPath({ body: { type: "Notification", data: entities }, params: { mapID: "map-1" }, query: {} }, {})
    const storedUrls = () => entities.map(doc => doc.downloadURL.value).sort()

    test("first time: the metadata (first) tried and not kept (no datapoints), the data mapped and kept; then the metadata skipped", async () => {
        assert.equal(await notify(orionEntities("rd_e_gerdreg")), "OK")
        assert.deepEqual(parsed, [urls("rd_e_gerdreg").metadata, urls("rd_e_gerdreg").data]) // CSV, TSV, HTML: not xml
        assert.deepEqual(storedUrls(), [urls("rd_e_gerdreg").data])
        assert.deepEqual(Object.keys(written), [urls("rd_e_gerdreg").data])
        // the daily check, or the copies of Idra: the metadata skipped without trying it, the data up to date
        parsed = []
        assert.equal(await notify([...orionEntities("rd_e_gerdreg"), ...orionEntities("rd_e_gerdreg", "-copy")]), "OK")
        assert.deepEqual(parsed, [])
        assert.deepEqual(storedUrls(), [urls("rd_e_gerdreg").data])
    })

    test("a dataset already stored: another distribution of it (another node, another url) skipped", async () => {
        addMirror()
        assert.equal(await notify([dataEntity("tran_r_rapa")]), "OK")
        const fromMirror = dataEntity("tran_r_rapa", "-mirror")
        fromMirror.downloadURL.value = mirror(fromMirror.downloadURL.value)
        assert.equal(await notify([fromMirror]), "OK")
        assert.deepEqual(parsed, [urls("tran_r_rapa").data])
        assert.deepEqual(storedUrls(), [urls("tran_r_rapa").data])
    })

    test("a distribution already stored keeps being updated (byteSize changed)", async () => {
        assert.equal(await notify(orionEntities("nama_10r_3gdp")), "OK")
        const data = dataEntity("nama_10r_3gdp")
        data.byteSize.value = "2000"
        parsed = []
        assert.equal(await notify([data]), "OK")
        assert.deepEqual(parsed, [urls("nama_10r_3gdp").data])
    })

    test("disabled (the behaviour without Idra): without skippingParams the metadata is mapped and stored too", async () => {
        config.orion.idra.enabled = false
        assert.equal(await notify(orionEntities("rd_e_gerdreg")), "OK")
        assert.deepEqual(parsed, [urls("rd_e_gerdreg").metadata, urls("rd_e_gerdreg").data])
        assert.deepEqual(storedUrls(), [urls("rd_e_gerdreg").metadata, urls("rd_e_gerdreg").data].sort())
        assert.deepEqual(requests, [])
    })

    test("Idra down: the behaviour without Idra, skippingParams included", async () => {
        failing = true
        config.orion.skippingParams = { accessUrl: ["regex:/sdmx/2\\.1/dataflow/"] }
        assert.equal(await notify(orionEntities("rd_e_gerdreg")), "OK")
        assert.deepEqual(parsed, [urls("rd_e_gerdreg").data])
        assert.deepEqual(storedUrls(), [urls("rd_e_gerdreg").data])
    })
})
