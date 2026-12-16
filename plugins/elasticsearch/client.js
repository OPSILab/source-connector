// Plugin elasticsearch: the client of Elasticsearch / OpenSearch - the checks of the configuration, the connection, the reading of what it
// holds, the origin of its documents. Used by its connector (connector.js, Source-Connector) and by its Simple search
// (search.js, Query-Engine). Its driver is required only when used.

const { connectionOf } = require("../../utils/sourceOrigins")

// ---- Elasticsearch / OpenSearch (their REST API, with the HTTP client of the suite: no driver)

const SEARCH_FIELD = /^[A-Za-z_@][A-Za-z0-9_@.-]*$/

// An index of elasticsearchConnectorConfig.indices: the errors of its configuration ([] when fine)
function checkSearchIndex(entry) {
    const errors = []
    if (!entry || typeof entry != "object")
        return ["not an object"]
    let url
    try {
        url = new URL(entry.connection?.url)
    }
    catch { }
    if (!url || !["http:", "https:"].includes(url.protocol))
        errors.push("connection.url is needed (http://host:9200 or https://...)")
    if (!(typeof entry.index == "string" && entry.index && !/[\s/?#]/.test(entry.index)))
        errors.push("index is needed (a name, a pattern logs-*, or several separated by commas)")
    if (entry.client !== undefined && !["elasticsearch", "opensearch"].includes(entry.client))
        errors.push("client must be elasticsearch or opensearch")
    if (entry.query !== undefined && (entry.query === null || typeof entry.query != "object" || Array.isArray(entry.query)))
        errors.push("query must be an object (a query of the Query DSL)")
    if (entry.incrementalField !== undefined && !(typeof entry.incrementalField == "string" && SEARCH_FIELD.test(entry.incrementalField)))
        errors.push(`incrementalField must be a field: ${JSON.stringify(entry.incrementalField)}`)
    if (entry.startValue !== undefined && !entry.incrementalField)
        errors.push("startValue needs incrementalField")
    return errors
}

// The url of a path of the index: the patterns (*) and the lists (,) kept
function searchUrl(entry, path) {
    const base = entry.connection.url.replace(/\/+$/, "")
    const index = entry.index.split(",").map(part => encodeURIComponent(part.trim()).replace(/%2A/g, "*")).join(",")
    return path.startsWith("/_search/scroll") ? base + path : `${base}/${index}${path}`
}

// The headers of the requests: basic (user / password), apiKey (Elasticsearch: "ApiKey <base64>"), and connection.headers
function searchHeaders(connection) {
    const headers = { "Content-Type": "application/json", ...(connection.headers || {}) }
    if (connection.apiKey)
        headers.Authorization = "ApiKey " + connection.apiKey
    else if (connection.user)
        headers.Authorization = "Basic " + Buffer.from(`${connection.user}:${connection.password || ""}`).toString("base64")
    return headers
}

async function searchPost(entry, path, body, timeout) {
    const httpClient = require("../../utils/httpClient")
    const response = await httpClient.post(searchUrl(entry, path), body, { headers: searchHeaders(entry.connection), ...(timeout ? { timeout } : {}) })
    return response.data
}

// The query of the source (match_all without one) with other conditions
const searchQuery = (entry, ...conditions) => conditions.length
    ? { bool: { filter: [entry.query || { match_all: {} }, ...conditions] } }
    : (entry.query || { match_all: {} })

// The hits of a query, page by page (scroll: every hit once, whatever the shards); the scroll closed at the end
async function* searchScrollPages(entry, size, { query = searchQuery(entry), timeout, limit } = {}) {
    let answer = await searchPost(entry, "/_search?scroll=2m", { size, query, sort: ["_doc"] }, timeout)
    let scrollId = answer._scroll_id
    let read = 0
    try {
        for (; ;) {
            let hits = answer.hits?.hits || []
            if (limit !== undefined)
                hits = hits.slice(0, Math.max(0, limit - read))
            if (!hits.length)
                return
            yield hits
            read += hits.length
            if (limit !== undefined && read >= limit)
                return
            answer = await searchPost(entry, "/_search/scroll", { scroll: "2m", scroll_id: scrollId }, timeout)
            scrollId = answer._scroll_id || scrollId
        }
    }
    finally {
        if (scrollId) {
            const httpClient = require("../../utils/httpClient")
            await httpClient.delete(searchUrl(entry, "/_search/scroll"), { headers: searchHeaders(entry.connection), data: { scroll_id: scrollId }, ...(timeout ? { timeout } : {}) }).catch(() => { })
        }
    }
}

// The fields of the document of a hit: its _source, and the index it comes from (esIndex)
const hitFields = hit => ({ ...(hit._source || {}), esIndex: hit._index })

// An index (or a pattern) of Elasticsearch / OpenSearch: <client>://host:port/<index>, client elasticsearch (default)
// or opensearch
function searchOrigin(entry) {
    const connection = connectionOf(entry)
    let url
    try {
        url = new URL(connection.url)
    }
    catch {
        return undefined
    }
    if (typeof entry.index != "string" || !entry.index)
        return undefined
    const client = entry.client == "opensearch" ? "opensearch" : "elasticsearch"
    const port = url.port || (url.protocol == "https:" ? 443 : 9200)
    return `${client}://${url.hostname}:${port}/${entry.index}`
}

module.exports = { checkSearchIndex, searchUrl, searchHeaders, searchPost, searchQuery, searchScrollPages, hitFields, searchOrigin }
