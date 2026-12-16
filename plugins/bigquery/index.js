// Plugin bigquery: Google BigQuery, with the @google-cloud/bigquery driver (not installed with the suite).
// A database of the SQL connector (utils/sqlClients.js; the interface of the plugins: utils/plugins.js). The same
// folder is in the Source-Connector and the Query-Engine. Removing it: delete plugins/bigquery in both.

const { offsetLimit, driver } = require("../../utils/sqlCommon")

// ---- BigQuery (@google-cloud/bigquery)

// A value of BigQuery: TIMESTAMP a date; DATE / DATETIME / TIME their text (no time zone); INT64 (wrapped, exact) a
// number when exact, else text; NUMERIC its text
function bigqueryValue(value) {
    if (value === null || typeof value != "object" || value instanceof Date || Buffer.isBuffer(value))
        return value
    if (Array.isArray(value))
        return value.map(bigqueryValue)
    const kind = value.constructor?.name
    if (kind == "BigQueryTimestamp")
        return new Date(value.value)
    if (["BigQueryDate", "BigQueryDatetime", "BigQueryTime"].includes(kind))
        return value.value
    if (kind == "BigQueryInt") {
        const number = Number(value.value)
        return Number.isSafeInteger(number) ? number : String(value.value)
    }
    if (kind == "Big" || kind == "BigQueryRange" || kind == "Geography")
        return typeof value.value == "string" ? value.value : String(value)
    if (kind == "Object")
        return Object.fromEntries(Object.entries(value).map(([k, v]) => [k, bigqueryValue(v)]))
    return value
}

async function openBigquery(connection) {
    const { BigQuery } = driver("@google-cloud/bigquery")
    const { host, database, options = {} } = connection
    const { location, ...clientOptions } = options
    const bigquery = new BigQuery({ projectId: host, ...clientOptions })
    const run = async (query, params) => {
        const [job] = await bigquery.createQueryJob({
            query, ...(params.length ? { params } : {}), location,
            defaultDataset: { projectId: host, datasetId: database }, useLegacySql: false
        })
        const [rows, , response] = await job.getQueryResults({ autoPaginate: true, wrapIntegers: true })
        return { rows, fields: response?.schema?.fields || (await job.getMetadata())[0]?.statistics?.query?.schema?.fields || [] }
    }
    return {
        async query(sql, params = []) {
            return (await run(sql, params)).rows.map(row => bigqueryValue({ ...row }))
        },
        async columns(sql) {
            return (await run(sql, [])).fields.map(field => field.name)
        },
        close: async () => { }
    }
}

const sqlClients = {
    bigquery: { driver: "@google-cloud/bigquery", open: openBigquery, placeholder: () => "?", page: offsetLimit, quote: n => "`" + String(n).replace(/`/g, "\\`") + "`", text: c => `CAST(${c} AS STRING)`, backslashLike: true, optionalDriver: true }
}

module.exports = {
    apiVersion: 1,
    id: "bigquery",
    name: "BigQuery",
    description: "Google BigQuery, with the @google-cloud/bigquery driver (not installed with the suite).",
    sqlClients,
    helpers: { bigqueryValue }
}
