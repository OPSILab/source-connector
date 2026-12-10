// APIs read with a POST (method "post", body): incremental, with the dates in the query string or in the body
// (incrementalParams.in "body"), paginated, not incremental. On real MongoDB and PostgreSQL (see helpers/db.js); the
// API is a fake httpClient (get / post replaced, the requests recorded).
const { load, config } = require("./helpers/env")
const db = require("./helpers/db")
const { test, describe, before, after, beforeEach, afterEach } = require("node:test")
const assert = require("node:assert/strict")
const { loadApiConnector } = require("./helpers/apiConnector")

const URL_A = "https://observatory.example/stats"
const DAY = 24 * 3600 * 1000
const ymd = date => date.toISOString().slice(0, 10)

let pollAPI, Source, fake

before(async () => {
    await db.setup(__filename)
    Source = load("utils/collections.js").collectionModel("api")
    pollAPI = await loadApiConnector()
})
after(db.teardown)
beforeEach(db.clean)
afterEach(() => fake?.restore())

// httpClient.get / post replaced: every request recorded ({ method, url, params, body }), answered by answer(request)
function fakeApi(answer = () => [{ visits: 1 }]) {
    const httpClient = require("../utils/httpClient")
    const real = { get: httpClient.get, post: httpClient.post }
    const api = { requests: [] }
    const record = (method, url, body, options) => {
        const request = { method, url, params: structuredClone(options?.params), body: body instanceof URLSearchParams ? body.toString() : structuredClone(body) }
        api.requests.push(request)
        return { data: structuredClone(answer(request)) }
    }
    httpClient.get = async (url, options) => record("get", url, undefined, options)
    httpClient.post = async (url, body, options) => record("post", url, body, options)
    api.restore = () => Object.assign(httpClient, real)
    return api
}

// as the Soller observatory: POST, a day per request, start and end inclusive (the same day), the dates in the body
const observatory = (extra = {}, params = {}) => ({
    name: "Observatory",
    url: URL_A,
    method: "post",
    body: { format: "json" },
    queryParams: { source: "matomo", report: "all" },
    incremental: true,
    incrementalParams: {
        in: "body",
        startDateParam: "start_date", endDateParam: "end_date",
        startDateValue: ymd(new Date(Date.now() - 3 * DAY)),
        startDateLogic: "inclusive", endDateLogic: "inclusive",
        startDateFormat: "YYYY-MM-DD", endDateFormat: "YYYY-MM-DD",
        alignToDays: true, maxWindow: DAY, ...params
    },
    ...extra
})
const days = n => Array.from({ length: n }, (_, k) => ymd(new Date(Date.now() - (n - k) * DAY)))

describe("incremental API read with a POST", () => {
    test('incrementalParams.in "body": the dates in the JSON body with api.body, the queryParams in the query string', async () => {
        fake = fakeApi()
        config.apiConnectorConfig.apiUrls = [observatory()]
        await pollAPI()
        assert.deepEqual(fake.requests, days(3).map(day => ({
            method: "post", url: URL_A,
            params: { source: "matomo", report: "all" },
            body: { format: "json", start_date: day, end_date: day }
        })))
        // the records carry the dates of their request, as with the dates in the query string
        const stored = (await db.docs(Source)).map(doc => [doc.start_date, doc.end_date]).sort()
        assert.deepEqual(stored, days(3).map(day => [day, day]))

        fake.requests.length = 0
        await pollAPI()
        assert.deepEqual(fake.requests, []) // already polled today
    })

    test("without incrementalParams.in: a POST of api.body, the dates in the query string (as with a GET)", async () => {
        fake = fakeApi()
        config.apiConnectorConfig.apiUrls = [observatory({}, { in: undefined })]
        await pollAPI()
        assert.equal(fake.requests.length, 3)
        const [day] = days(3)
        assert.deepEqual(fake.requests[0], { method: "post", url: URL_A, params: { source: "matomo", report: "all", start_date: day, end_date: day }, body: { format: "json" } })
    })

    test("no api.body: the body holds only the dates; a form (URLSearchParams): the dates added to it", async () => {
        fake = fakeApi()
        config.apiConnectorConfig.apiUrls = [observatory({ body: undefined, queryParams: undefined })]
        await pollAPI()
        const [day] = days(3)
        assert.deepEqual(fake.requests[0].body, { start_date: day, end_date: day })
        assert.deepEqual(fake.requests[0].params, {})

        await db.clean()
        fake.restore()
        fake = fakeApi()
        config.apiConnectorConfig.apiUrls = [observatory({ body: new URLSearchParams({ format: "csv" }) })]
        await pollAPI()
        assert.equal(fake.requests[0].body, `format=csv&start_date=${day}&end_date=${day}`)
    })

    test('the same param for start and end, in the body: both dates in a list', async () => {
        fake = fakeApi()
        config.apiConnectorConfig.apiUrls = [observatory({}, { startDateParam: "period", endDateParam: "period" })]
        await pollAPI()
        const [day] = days(3)
        assert.deepEqual(fake.requests[0].body, { format: "json", period: [day, day] })
    })

    test('incrementalParams.in "body" with a GET: no body, the dates stay in the query string', async () => {
        fake = fakeApi()
        config.apiConnectorConfig.apiUrls = [observatory({ method: undefined })]
        await pollAPI()
        const [day] = days(3)
        assert.deepEqual(fake.requests[0], { method: "get", url: URL_A, params: { source: "matomo", report: "all", start_date: day, end_date: day }, body: undefined })
    })

    test("paginated: offset and limit in the query string, the dates in the body, every page of every window", async () => {
        // two pages a window: 2 records at offset 0, none at offset 2
        fake = fakeApi(request => request.params.offset === 0 ? [{ visits: 1 }, { visits: 2 }] : [])
        config.apiConnectorConfig.apiUrls = [observatory({
            incrementalParams: { ...observatory().incrementalParams, startDateValue: ymd(new Date(Date.now() - 2 * DAY)) },
            pagination: { offsetParam: "offset", limitParam: "limit", limit: 2, condition: response => response.data.length > 0 }
        })]
        await pollAPI()
        assert.deepEqual(fake.requests.map(r => [r.method, r.params.offset, r.params.limit, r.params.start_date, r.body.start_date, r.body.end_date]),
            days(2).flatMap(day => [["post", 0, 2, undefined, day, day], ["post", 2, 2, undefined, day, day]]))
        assert.equal((await db.docs(Source)).length, 4)
    })
})

describe("API not incremental read with a POST", () => {
    test("as before: a POST of api.body, no query params", async () => {
        fake = fakeApi(() => [{ id: 1 }, { id: 2 }])
        config.apiConnectorConfig.apiUrls = [{ name: "Snapshot", url: URL_A, method: "POST", body: { report: "all" } }]
        await pollAPI()
        assert.deepEqual(fake.requests, [{ method: "post", url: URL_A, params: undefined, body: { report: "all" } }])
        assert.equal((await db.docs(Source)).length, 2)
    })
})
