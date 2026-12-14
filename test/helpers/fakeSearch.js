// A small Elasticsearch / OpenSearch for the tests: the part of the REST API the suite uses (search with a size, a
// query and a sort; scroll; clear scroll), on documents in memory. The queries understood: match_all, bool (filter,
// must, should with minimum_should_match), term, range (dates as ISO text, compared and sorted as epoch milliseconds
// as Elasticsearch does), exists, simple_query_string / query_string (the value, any case, in the JSON of the
// document). Anything else: 400. Same file in the Source-Connector and the Query-Engine tests.
const http = require("http")

const valueAt = (doc, path) => path.split(".").reduce((value, key) => value == null ? undefined : value[key], doc)
const DATE = /^\d{4}-\d{2}-\d{2}(T[\d:.]+(Z|[+-]\d{2}:?\d{2})?)?$/
const sortValue = value => typeof value == "string" && DATE.test(value) ? Date.parse(value) : value

function matches(query, source) {
    const [kind] = Object.keys(query || {})
    const spec = query?.[kind]
    switch (kind) {
        case "match_all":
            return true
        case "bool": {
            const all = [...(spec.filter || []), ...(spec.must || [])].every(q => matches(q, source))
            const should = spec.should || []
            const needed = spec.minimum_should_match ?? (should.length && !spec.filter && !spec.must ? 1 : 0)
            return all && should.filter(q => matches(q, source)).length >= needed
        }
        case "term": {
            const [field] = Object.keys(spec)
            const expected = typeof spec[field] == "object" ? spec[field].value : spec[field]
            const value = valueAt(source, field)
            return Array.isArray(value) ? value.includes(expected) : value === expected
        }
        case "range": {
            const [field] = Object.keys(spec)
            const value = sortValue(valueAt(source, field))
            if (value === undefined || value === null)
                return false
            const b = spec[field]
            return (b.gt === undefined || value > sortValue(b.gt)) && (b.gte === undefined || value >= sortValue(b.gte))
                && (b.lt === undefined || value < sortValue(b.lt)) && (b.lte === undefined || value <= sortValue(b.lte))
        }
        case "exists": {
            const value = valueAt(source, spec.field)
            return value !== undefined && value !== null
        }
        case "simple_query_string":
        case "query_string": {
            const text = String(spec.query).replace(/^\*|\*$/g, "").replace(/\\(.)/g, "$1").toLowerCase()
            return JSON.stringify(source).toLowerCase().includes(text)
        }
        default:
            throw Object.assign(new Error(`query ${kind} not understood by the fake`), { status: 400 })
    }
}

async function startFakeSearch() {
    const indices = {}       // name -> [{ _id, _source }]
    const scrolls = new Map() // id -> remaining hits
    const requests = []
    let nextScroll = 1

    const resolve = pattern => Object.keys(indices).filter(name => pattern.split(",").some(part => new RegExp("^" + decodeURIComponent(part).split("*").map(s => s.replace(/[.+?^${}()|[\]\\]/g, "\\$&")).join(".*") + "$").test(name)))

    function search(names, body) {
        let hits = names.flatMap(name => indices[name].map(doc => ({ _index: name, ...doc })))
            .filter(hit => matches(body.query || { match_all: {} }, hit._source))
        const [sort] = body.sort || []
        if (sort && typeof sort == "object") {
            const [field] = Object.keys(sort)
            hits = hits.map(hit => ({ ...hit, sort: [sortValue(valueAt(hit._source, field))] }))
                .sort((a, b) => a.sort[0] < b.sort[0] ? -1 : a.sort[0] > b.sort[0] ? 1 : 0)
        }
        return hits
    }

    const server = http.createServer((req, res) => {
        let raw = ""
        req.on("data", chunk => raw += chunk)
        req.on("end", () => {
            const url = new URL(req.url, "http://x")
            const body = raw ? JSON.parse(raw) : {}
            requests.push({ method: req.method, path: url.pathname, query: Object.fromEntries(url.searchParams), headers: req.headers, body })
            const send = (status, data) => { res.writeHead(status, { "Content-Type": "application/json" }); res.end(JSON.stringify(data)) }
            try {
                if (url.pathname == "/_search/scroll") {
                    if (req.method == "DELETE") {
                        scrolls.delete(body.scroll_id)
                        return send(200, { succeeded: true })
                    }
                    const scroll = scrolls.get(body.scroll_id)
                    if (!scroll)
                        return send(404, { error: "no scroll" })
                    const page = scroll.hits.splice(0, scroll.size)
                    return send(200, { _scroll_id: body.scroll_id, hits: { hits: page } })
                }
                const match = url.pathname.match(/^\/([^/]+)\/_search$/)
                if (!match || req.method != "POST")
                    return send(404, { error: "not found" })
                const hits = search(resolve(match[1]), body)
                const size = body.size ?? 10
                if (url.searchParams.has("scroll")) {
                    const id = "scroll-" + nextScroll++
                    scrolls.set(id, { hits: hits.slice(size), size })
                    return send(200, { _scroll_id: id, hits: { hits: hits.slice(0, size) } })
                }
                return send(200, { hits: { hits: hits.slice(0, size) } })
            }
            catch (error) {
                send(error.status || 500, { error: error.message })
            }
        })
    })
    await new Promise(resolve => server.listen(0, "127.0.0.1", resolve))
    return {
        url: `http://127.0.0.1:${server.address().port}`,
        indices, requests, scrolls,
        put: (index, docs) => { indices[index] = docs.map(({ _id, ...source }) => ({ _id: String(_id), _source: source })) },
        close: () => new Promise(resolve => server.close(resolve))
    }
}

module.exports = { startFakeSearch }
