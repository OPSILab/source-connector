// The dataset of an Orion distribution, according to Idra (the catalogue that puts the distributions in Orion). An Orion
// DistributionDCAT-AP does not say which dataset it belongs to, and its id is not the id of the distribution in Idra:
// only the url links them. With orion.idra.enabled the Source-Connector reads the whole catalogue of Idra
//   GET  <baseUrl>/client/cataloguesInfo   -> the nodes [{ id, name, ... }]
//   POST <baseUrl>/client/search           -> { count, results: [dataset { identifier, distributions: [...] }] },
//                                             page by page (rows / start) until count
// and indexes every distribution by its urls (downloadURL and accessURL) with its dataset: the identifier, else the DOI
// in otherIdentifier, else the landing page, else the id of Idra (the same dataset in two nodes is one).
// datasetOf(url) gives executeRequest (api/services/service.js) the dataset of a new distribution and all the urls of
// that dataset: once one of them is stored (mapped successfully), the other distributions of the dataset are skipped.
// When Idra cannot tell (disabled, unreachable, the url unknown to it), nothing is decided: the behaviour without Idra.
//
// The catalogue is kept for idra.cacheTtl; a url not found makes it read again (at most every idra.retryAfter: Idra
// creates the Orion entities right after harvesting, so an unknown url usually means a catalogue read before). Read
// with fetch, not with utils/httpClient: the status log saves the headers as they are, and idra.headers may hold a token.
const config = require("../config")
const logger = require("percocologger")

let catalogue = null      // { datasets: Map(key -> Set(url)), byUrl: Map(url -> key), readAt }
let reading = null        // the read in progress (one at a time)
let lastAttempt = 0

function settings() {
    const idra = config.orion?.idra || {}
    const positive = (value, fallback) => Number(value) > 0 ? Number(value) : fallback
    return {
        enabled: idra.enabled === true,
        baseUrl: typeof idra.baseUrl == "string" ? idra.baseUrl.trim().replace(/\/+$/, "").replace(/\/client$/, "") : "",
        timeout: positive(idra.timeout, 30000),
        cacheTtl: positive(idra.cacheTtl, 3600000),
        retryAfter: positive(idra.retryAfter, 60000),
        pageSize: positive(idra.pageSize, 100),
        language: typeof idra.language == "string" && idra.language ? idra.language : "en",
        headers: idra.headers && typeof idra.headers == "object" ? idra.headers : {}
    }
}

function isEnabled() {
    const { enabled, baseUrl } = settings()
    return enabled && !!baseUrl
}

function normalizeUrl(url) {
    if (typeof url != "string" || !url.trim())
        return ""
    try {
        return new URL(url.trim()).href
    }
    catch {
        return url.trim()
    }
}

function datasetKey(dataset) {
    for (const key of [dataset.identifier, dataset.otherIdentifier, dataset.landingPage, dataset.id]) {
        const value = Array.isArray(key) ? key.find(item => typeof item == "string" && item.trim()) : key
        if (typeof value == "string" && value.trim())
            return value.trim()
    }
    return ""
}

async function call(url, options, timeout, headers) {
    const response = await fetch(url, {
        ...options,
        headers: { Accept: "application/json", ...(options.body ? { "Content-Type": "application/json" } : {}), ...headers },
        signal: AbortSignal.timeout(timeout)
    })
    const text = await response.text()
    if (!response.ok)
        throw new Error(`${options.method || "GET"} ${url}: ${response.status} ${text.slice(0, 200)}`)
    return JSON.parse(text)
}

// The whole catalogue of Idra, indexed
async function readCatalogue() {
    const { baseUrl, timeout, pageSize, language, headers } = settings()
    const started = Date.now()
    const nodes = await call(baseUrl + "/client/cataloguesInfo", { method: "GET" }, timeout, headers)
    const nodeIds = (Array.isArray(nodes) ? nodes : []).map(node => node?.id).filter(id => id !== undefined && id !== null && id !== "")
    const datasets = new Map()
    const byUrl = new Map()
    let start = 0, count = Infinity, pages = 0
    while (start < count && nodeIds.length) {
        const page = await call(baseUrl + "/client/search", {
            method: "POST",
            body: JSON.stringify({
                filters: [{ field: "ALL", value: "" }],
                live: false,
                euroVocFilter: { euroVoc: false },
                sort: { field: "id", mode: "asc" },
                rows: pageSize,
                start,
                nodes: nodeIds,
                language
            })
        }, timeout, headers)
        const results = Array.isArray(page?.results) ? page.results : []
        count = Number(page?.count) >= 0 ? Number(page.count) : start + results.length
        pages++
        for (const dataset of results) {
            const key = datasetKey(dataset)
            if (!key)
                continue
            for (const item of Array.isArray(dataset.distributions) ? dataset.distributions : [])
                for (const raw of [item?.downloadURL, item?.accessURL]) {
                    const url = normalizeUrl(raw)
                    if (!url)
                        continue
                    if (!datasets.has(key))
                        datasets.set(key, new Set())
                    // as written in Idra too: the url stored with the entity is the one of Orion, not normalized
                    datasets.get(key).add(url).add(raw.trim())
                    if (!byUrl.has(url))
                        byUrl.set(url, key)
                }
        }
        if (!results.length)
            break
        start += results.length
    }
    logger.info(`Idra catalogue read: ${datasets.size} datasets, ${byUrl.size} urls, ${nodeIds.length} nodes, ${pages} pages, ${Date.now() - started}ms`)
    return { datasets, byUrl, readAt: Date.now() }
}

// The catalogue, read again when older than cacheTtl (or `force`), at most every retryAfter after a failure or a forced
// read; null when it could never be read
async function getCatalogue(force = false) {
    const { cacheTtl, retryAfter } = settings()
    const now = Date.now()
    if (catalogue && now - catalogue.readAt <= cacheTtl && !force)
        return catalogue
    if (reading)
        return reading
    if (now - lastAttempt < retryAfter)
        return catalogue // read (or tried) too recently: what there is, possibly nothing
    lastAttempt = now
    reading = readCatalogue()
        .then(read => catalogue = read)
        .catch(error => {
            logger.warn(`Idra catalogue not read${catalogue ? " (the previous one is kept)" : ""}:`, error.message)
            return catalogue
        })
        .finally(() => reading = null)
    return reading
}

// The dataset of the distribution at `url`:
//   { dataset, urls }      its key and every url of its distributions (in Idra, as written and normalized)
//   { unknown: reason }    Idra cannot tell (the behaviour without Idra applies)
async function datasetOf(url) {
    if (!isEnabled())
        return { unknown: "disabled" }
    const key = normalizeUrl(url)
    let read = await getCatalogue()
    let dataset = read?.byUrl.get(key)
    if (!dataset && read) {
        read = await getCatalogue(true) // harvested after the last read?
        dataset = read?.byUrl.get(key)
    }
    if (!read)
        return { unknown: "the Idra catalogue could not be read" }
    if (!dataset)
        return { unknown: "url not in the Idra catalogue" }
    return { dataset, urls: [...read.datasets.get(dataset)] }
}

// Tests: forget the catalogue
function reset() {
    catalogue = null
    reading = null
    lastAttempt = 0
}

module.exports = { datasetOf, getCatalogue, isEnabled, normalizeUrl, reset }
