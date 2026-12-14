// The Data Model Mapper for data already read (the answer of an API of apiConnectorConfig.apiUrls with a mapID): the
// data sent in the body (sourceData, not a url: the API needs its own authentication, pages, windows), mapped with the
// map `mapID` by POST mapEndpoint (no streamed session: an answer, or a page of it, at a time), the mapped objects
// back. In batches of batchSize items (each item is mapped on its own). The same file is in the Source-Connector
// (apiConnector: what is stored) and the Query-Engine (Simple search, simpleSearchOptions.api.mappedApis "mapped").
//
//   const mapped = await mapItems(items, { mapID, endpoint: config.mapEndpoint, getToken: force => token })
//
// getToken(force): the bearer token of the mapper (force: a new one, after a 401 / 403: asked once more). An error of
// the mapper: thrown, nothing mapped (the caller stores nothing of that answer).

const httpClient = require("./httpClient")

const DEFAULT_BATCH = 1000
const REPORTS = ["MAPPING_REPORT", "ORION_REPORT"]

// The settings of the mapping of an API: its mapID, the type of its data (json, or csv / xml... for an answer that is
// text) and the batch size; undefined: the API is not mapped
function mappingOf(api) {
    if (typeof api?.mapID != "string" || !api.mapID)
        return undefined
    const size = Number(api.mapBatchSize)
    return {
        mapID: api.mapID,
        sourceDataType: typeof api.mapSourceDataType == "string" && api.mapSourceDataType ? api.mapSourceDataType : "json",
        batchSize: Number.isInteger(size) && size > 0 ? size : DEFAULT_BATCH
    }
}

function batchesOf(items, size) {
    if (!Array.isArray(items))
        return [items]
    const batches = []
    for (let i = 0; i < items.length; i += size)
        batches.push(items.slice(i, i + size))
    return batches
}

async function mapBatch(data, { mapID, sourceDataType, endpoint, getToken, timeout }) {
    for (let attempt = 0; ; attempt++) {
        let response
        try {
            const token = getToken ? await getToken(attempt > 0) : undefined
            response = await httpClient.post(endpoint, {
                sourceData: data, sourceDataType, mapID,
                decodeOptions: { decodeFrom: sourceDataType },
                config: { NGSI_entity: false, ignoreValidation: true, writers: [], disableAjv: true, mappingReport: false }
            }, { headers: token ? { Authorization: `Bearer ${token}` } : {}, ...(timeout ? { timeout } : {}) })
        }
        catch (error) {
            const status = error?.response?.status
            if (attempt == 0 && (status == 401 || status == 403))
                continue // the token refused: once more with a new one
            throw Object.assign(new Error(`Data Model Mapper, map ${mapID}: ${status ? "HTTP " + status : error?.message || error}`), { response: error?.response })
        }
        let output = response.data
        if (!Array.isArray(output))
            throw new Error(`Data Model Mapper, map ${mapID}: the answer is not a list of objects`)
        if (REPORTS.some(report => output[output.length - 1]?.[report]))
            output = output.slice(0, -1)
        // X-Output-Count: the objects the mapper sent (a body cut on the way has fewer)
        const count = Number(response.headers?.["x-output-count"])
        if (Number.isInteger(count) && count != output.length)
            throw new Error(`Data Model Mapper, map ${mapID}: ${output.length} objects received, ${count} sent`)
        return output
    }
}

// The items mapped (all of them, or an error)
async function mapItems(items, { mapID, sourceDataType = "json", batchSize = DEFAULT_BATCH, endpoint, getToken, timeout }) {
    if (!endpoint)
        throw new Error("mapEndpoint is not set: the APIs with a mapID cannot be mapped")
    const mapped = []
    for (const batch of batchesOf(items, batchSize))
        if (!Array.isArray(batch) || batch.length)
            mapped.push(...await mapBatch(batch, { mapID, sourceDataType, endpoint, getToken, timeout }))
    return mapped
}

module.exports = { mappingOf, mapItems }
