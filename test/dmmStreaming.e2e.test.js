// End to end with the REAL Data Model Mapper: an Orion notification of a Eurostat SDMX distribution goes through the
// real router, controller and service (executeRequest, readMappingSession) to a mapper started from its repository,
// which downloads the dataset from a local "Eurostat" and streams the datapoints in parts (GET /output, /feedback,
// /reportSync). Only the databases of the Source-Connector and Keycloak are replaced by stubs, as in
// notifyQueue.test.js. The mapper, its fixtures and its test MongoDB database come from data-model-mapper/backend
// (tests/integration/helpers/harness.js).
//
// Skipped unless DMM_E2E_BACKEND points to the backend folder of the Data Model Mapper:
//   DMM_E2E_BACKEND=../../data-model-mapper/backend DMM_TEST_MONGO=mongodb://localhost:27077/DataModelMapper_e2e_test \
//     node --test test/dmmStreaming.e2e.test.js
// (DMM_TEST_MONGO: a database dropped at start, its name must end with "test"; default: the mongo of the mapper's
// config.js with "_integration_test" appended.) The mapper needs its node_modules installed.
const { stub, load, config, resetConfig } = require("./helpers/env")
const { test, describe, before, after, beforeEach } = require("node:test")
const assert = require("node:assert/strict")
const path = require("path")
const fs = require("fs")
const express = require("express")

const BACKEND = process.env.DMM_E2E_BACKEND && path.resolve(process.env.DMM_E2E_BACKEND)
const skip = !BACKEND ? "DMM_E2E_BACKEND not set (path of data-model-mapper/backend)" : false
// the mapper and the local Eurostat are on 127.0.0.1: never through a proxy of the environment
process.env.NO_PROXY = [process.env.NO_PROXY, "127.0.0.1", "localhost"].filter(Boolean).join(",")
process.env.no_proxy = process.env.NO_PROXY

let entities = []
const valueAt = (doc, p) => p.split(".").reduce((value, key) => value?.[key], doc)
stub("api/models/Entity.js", {
    findOne: async filter => structuredClone(entities.find(doc => Object.entries(filter).every(([p, value]) => valueAt(doc, p) === value)) || null),
    findOneAndUpdate: async () => { },
    insertMany: async docs => { entities.push(...structuredClone(docs)) }
})
const dimensions = {}
stub("api/models/Dimensions.js", {
    findOne: async ({ survey }) => dimensions[survey] || null,
    findOneAndUpdate: async ({ survey }, doc) => { dimensions[survey] = doc }
})
stub("utils/keycloak.js", { updateJWT: async () => "e2e-token" })
const written = {}
const writerEvents = []
stub("utils/datapoints.js", {
    upsertDatapoints: async () => { throw new Error("upsertDatapoints not expected (a mapID is given)") },
    openDatapointsWriter: async (url, options) => {
        writerEvents.push({ url, replaceSurvey: options?.replaceSurvey })
        return {
            add: async rows => { written[url] = [...(written[url] || []), ...structuredClone(rows)] },
            close: async () => { writerEvents.push({ url, closed: true }) },
            surveys: () => [...new Set((written[url] || []).map(row => row.survey))]
        }
    }
})
const cacheRefreshes = []
stub("utils/cacheRefresh.js", { refreshQueryEngineCache: async surveys => { cacheRefreshes.push(surveys) } })
stub("utils/sourceRecords.js", { replaceRecords: async () => { throw new Error("replaceRecords not expected") } })
stub("inputConnectors/minioConnector.js", {})
stub("inputConnectors/orionConnector.js", {})
stub("inputConnectors/apiConnector.js", { pollAPI: async () => { } })

config.orion.attrWithUrl = "downloadURL"
const router = load("api/routes/router.js")

const MAP_ID = "map-e2e"
// The metadata distributions in Orion (format XML, the dataflow of the dataset instead of the data): notified like the
// others, they must be skipped (orion.skippingParams) and never stored. Hardcoded, as they are in Orion.
const METADATA_DISTRIBUTIONS = [
    "https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/dataflow/ESTAT/bd_hgnace_r?references=descendants&detail=referencepartial&format=sdmx_2.1_generic&compressed=true",
    "https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/dataflow/ESTAT/bd_salge1_nace_r?references=descendants&detail=referencepartial&format=sdmx_2.1_generic&compressed=true",
    "https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/dataflow/ESTAT/bd_salge1_size_r?references=descendants&detail=referencepartial&format=sdmx_2.1_generic&compressed=true",
    "https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/dataflow/ESTAT/edat_lfse_22?references=descendants&detail=referencepartial&format=sdmx_2.1_generic&compressed=true",
    "https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/dataflow/ESTAT/educ_uoe_enra14?references=descendants&detail=referencepartial&format=sdmx_2.1_generic&compressed=true",
    "https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/dataflow/ESTAT/educ_uoe_enrt06?references=descendants&detail=referencepartial&format=sdmx_2.1_generic&compressed=true",
    "https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/dataflow/ESTAT/tran_r_elvehst?references=descendants&detail=referencepartial&format=sdmx_2.1_generic&compressed=true"
]
const OBSERVATIONS = 2012 // tests/fixtures/eurostat of the mapper (NAMA_10R_3GDP slice)

let harness, client, dmm, eurostat, server, baseUrl

// A notification of Orion: one Eurostat SDMX distribution, as Idra puts it there
const notification = (name, url) => ({
    type: "Notification",
    subscriptionId: "urn:ngsi-ld:Subscription:e2e",
    data: [{
        id: "urn:ngsi-ld:DistributionDCAT-AP:id:" + name,
        type: "DistributionDCAT-AP",
        title: { type: "Property", value: { en: "Download dataset in SDMX 2.1 format" } },
        format: { type: "Property", value: "XML" },
        mediaType: { type: "Property", value: "application/xml" },
        byteSize: { type: "Property", value: "10350" },
        checksum: { type: "Property", value: "" },
        downloadURL: { type: "Property", value: url },
        accessUrl: { type: "Property", value: url }
    }]
})
const notify = body => fetch(`${baseUrl}/orion/subscribe/${MAP_ID}`, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) })
    .then(async res => ({ status: res.status, text: await res.text() }))

// the notification queue answers at once: wait until it is empty
async function settled() {
    for (let i = 0; i < 600; i++) {
        const { queue } = await fetch(`${baseUrl}/queue`).then(res => res.json())
        if (queue === 0)
            return
        await new Promise(resolve => setTimeout(resolve, 100))
    }
    throw new Error("the notification queue did not empty in 60 s")
}

// the parts the mapper wrote for its sessions (./output/<id>/<n>.json in its working folder)
function mapperParts() {
    const out = path.join(dmm.workDir, "output")
    return fs.readdirSync(out, { withFileTypes: true }).filter(entry => entry.isDirectory())
        .flatMap(dir => fs.readdirSync(path.join(out, dir.name)).map(file => fs.readFileSync(path.join(out, dir.name, file), "utf8")))
}

describe("Source-Connector -> real Data Model Mapper (streamed sessions, Eurostat datasets of Orion)", { skip }, () => {
    before(async () => {
        harness = require(path.join(BACKEND, "tests/integration/helpers/harness.js"))
        client = require(path.join(BACKEND, "tests/integration/helpers/client.js"))
        eurostat = await harness.startEurostat()
        dmm = await harness.startDmm(await harness.connectTestDb(), { batch: 500, sessionLocation: { filesystem: true, mongo: false } })
        const app = express()
        app.use(express.json())
        app.use("/api", router)
        await new Promise(resolve => { server = app.listen(0, "127.0.0.1", resolve) })
        baseUrl = `http://127.0.0.1:${server.address().port}/api`
        await new Promise(resolve => setImmediate(resolve)) // the Keycloak token of service.js
    })
    after(async () => {
        server?.close()
        await dmm?.stop()
        await eurostat?.stop()
        await require(path.join(BACKEND, "node_modules/mongoose")).disconnect()
    })
    beforeEach(() => {
        resetConfig()
        Object.assign(config, {
            getMapEndpoint: dmm.api + "/map", mapEndpoint: dmm.api + "/map/transform", parseEndpoint: dmm.api + "/parse",
            sessionEndpoint: dmm.api + "/output?", reportEndpoint: dmm.api + "/reportSync", feedbackEndpoint: dmm.api + "/feedback"
        })
        config.orion.attrWithUrl = "downloadURL"
        config.authConfig.disableAuth = true
        entities = []
        writerEvents.length = 0
        cacheRefreshes.length = 0
        for (const key of Object.keys(written))
            delete written[key]
    })

    test("map registered for the distribution: mapped in parts, every datapoint stored, entity stored, cache refreshed", async () => {
        const url = eurostat.orionUrl("nama_10r_3gdp")
        await client.registerMap(dmm.api, "NAMA_10R_3GDP", url)
        const answer = await notify(notification("nama-map", url))
        assert.equal(answer.status, 200)
        await settled()
        const rows = written[url] || []
        assert.equal(rows.length, OBSERVATIONS, "datapoints stored")
        assert.ok(rows.every(row => row.fromUrl === url && row.survey === "NAMA_10R_3GDP" && typeof row.value == "number"))
        assert.equal(new Set(rows.map(row => JSON.stringify(row.obs))).size, OBSERVATIONS, "no observation twice")
        assert.deepEqual(writerEvents, [{ url, replaceSurvey: true }, { url, closed: true }])
        assert.deepEqual(entities.map(entity => entity.entityId), ["urn:ngsi-ld:DistributionDCAT-AP:id:nama-map"])
        assert.deepEqual(cacheRefreshes, [["NAMA_10R_3GDP"]])
        assert.ok(dimensions.NAMA_10R_3GDP, "dimensions of the survey updated")
        // every part acknowledged and emptied on the mapper side (waitForFeedback + deleteAckedParts)
        assert.ok(mapperParts().length >= 5 && mapperParts().every(content => content === "[]"))
    })

    test("the same notification again, nothing changed: skipped, the mapper is not asked again", async () => {
        const url = eurostat.orionUrl("nama_10r_3gdp")
        entities = [{ ...notification("nama-map", url).data[0], entityId: "urn:ngsi-ld:DistributionDCAT-AP:id:nama-map" }]
        const before = eurostat.requests.length
        await notify(notification("nama-map", url))
        await settled()
        assert.equal(eurostat.requests.length, before, "no download")
        assert.deepEqual(written, {})
    })

    test("no map for the distribution (GET /map 404): parsed instead, every datapoint stored with its labels", async () => {
        const url = eurostat.genericUrl("nama_10r_3gdp") + "?format=sdmx_2.1_generic" // another distribution, no map
        await notify(notification("nama-parse", url))
        await settled()
        const rows = written[url] || []
        assert.equal(rows.length, OBSERVATIONS)
        assert.ok(rows.every(row => row.fromUrl === url && row.region && row.obsHR.unit !== row.obs.unit), "labels of the codelists")
        assert.deepEqual(entities.map(entity => entity.entityId), ["urn:ngsi-ld:DistributionDCAT-AP:id:nama-parse"])
    })

    test("every SDMX distribution of Orion in the mapper's fixtures (first 1000 observations each), metadata ones included", async () => {
        // tests/fixtures/eurostat/orion of the mapper: the datasets Orion points to, on a mock of the Eurostat API
        const manifest = harness.orionManifest()
        const datasets = Object.entries(manifest.datasets)
        if (!datasets.length)
            return assert.ok(true, "no Orion fixtures in the mapper (fetch-orion-datasets.js)")
        const mock = await harness.startEurostat({ fixtures: "orion" })
        try {
            const notifications = []
            for (const [code, entry] of datasets) {
                const url = mock.local(entry.downloadURL)
                // the light map registered as in production (assets/register-light-maps.mjs), when maps.js has one
                if (require(path.join(BACKEND, "assets/maps.js"))[entry.survey])
                    await client.registerMap(dmm.api, entry.survey, url)
                for (const id of entry.distributions) // Idra harvested some of them twice: same url, two ids
                    notifications.push({ id, url })
            }
            // the metadata distributions whose dataflow is in the fixtures (otherwise the mock answers 404)
            const metadata = METADATA_DISTRIBUTIONS
                .map(url => ({ code: url.match(/\/dataflow\/ESTAT\/([^?]+)/)[1], url }))
                .filter(({ code }) => fs.existsSync(path.join(harness.ORION_FIXTURES, "dataflow", code + ".xml.gz")))
            assert.ok(metadata.length, "some metadata distributions in the fixtures")
            for (const { code, url } of metadata)
                notifications.push({ id: "metadata-" + code, url: mock.local(url) })
            for (const { id, url } of notifications) {
                const body = notification(id, url)
                body.data[0].id = id
                assert.equal((await notify(body)).status, 200)
            }
            await settled()
            for (const [code, entry] of datasets) {
                const url = mock.local(entry.downloadURL)
                assert.equal((written[url] || []).length, entry.observations, code + ": datapoints stored")
                assert.ok(written[url].every(row => row.survey === entry.survey && row.fromUrl === url), code)
            }
            // one entity per dataset url (the second id of a doubled distribution is found by url and skipped);
            // the metadata distributions have no datapoints: not stored, tried again at their next notification
            assert.deepEqual(entities.map(entity => entity.entityId).sort(), datasets.map(([, entry]) => entry.distributions[0]).sort())
            // skipped by orion.skippingParams (accessUrl "regex:/sdmx/2\\.1/dataflow/" in config.template.js) before
            // reaching the mapper: never downloaded, never stored (the mapper's own answer to them, an error with no
            // datapoints, is checked in data-model-mapper/backend/tests/integration/orionDatasets.test.js)
            for (const { code, url } of metadata) {
                assert.ok(!mock.requests.includes(mock.local(url).slice(mock.local(url).indexOf("/eurostat/"))), code + ": metadata sent to the mapper")
                assert.equal(written[mock.local(url)], undefined, code + ": metadata stored")
            }
        } finally {
            await mock.stop()
        }
    })

    test("Eurostat answers asynchronously (queued, then AVAILABLE): every datapoint stored, not an empty dataset", async () => {
        eurostat.datasets.queued_e2e = eurostat.datasets.nama_10r_3gdp
        eurostat.asyncDatasets.queued_e2e = { processing: 2, final: "AVAILABLE" }
        const url = eurostat.orionUrl("queued_e2e")
        await client.registerMap(dmm.api, "NAMA_10R_3GDP", url)
        await notify(notification("queued", url))
        await settled()
        assert.equal((written[url] || []).length, OBSERVATIONS)
        assert.deepEqual(entities.map(entity => entity.entityId), ["urn:ngsi-ld:DistributionDCAT-AP:id:queued"])
    })

    test("Eurostat lets the extraction expire: nothing stored, the entity not stored (tried again at the next notification)", async () => {
        eurostat.datasets.expired_e2e = eurostat.datasets.nama_10r_3gdp
        eurostat.asyncDatasets.expired_e2e = { processing: 1, final: "EXPIRED" }
        const url = eurostat.orionUrl("expired_e2e")
        await client.registerMap(dmm.api, "NAMA_10R_3GDP", url)
        await notify(notification("expired", url))
        await settled()
        assert.deepEqual(written, {})
        assert.deepEqual(entities, [])
    })

    test("a distribution Eurostat does not have (404): the notification ends, nothing stored, entity not stored", async () => {
        const url = eurostat.orionUrl("not_a_dataset")
        await client.registerMap(dmm.api, "NAMA_10R_3GDP", url)
        const started = Date.now()
        await notify(notification("missing", url))
        await settled()
        assert.ok(Date.now() - started < 30000, "the session error is seen at once, not after the no-progress timeout")
        assert.ok(eurostat.requests.some(request => request.includes("/data/not_a_dataset")), "the mapper tried the download")
        assert.deepEqual(written, {})
        assert.deepEqual(entities, [], "not stored: tried again at the next notification")
    })
})
