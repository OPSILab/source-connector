// Plugin clickhouse: ClickHouse through its HTTP interface, with the @clickhouse/client driver of the suite.
// A database of the SQL connector (utils/sqlClients.js; the interface of the plugins: utils/plugins.js). The same
// folder is in the Source-Connector and the Query-Engine. Removing it: delete plugins/clickhouse in both.

const { doubleQuoted, offsetLimit, driver } = require("../../utils/sqlCommon")

// ---- ClickHouse (@clickhouse/client: its HTTP interface)

// The type of a param, from its value
function clickhouseType(value) {
    if (value instanceof Date)
        return "DateTime64(3)"
    if (typeof value == "bigint")
        return "Int64"
    if (typeof value == "number")
        return Number.isInteger(value) ? "Int64" : "Float64"
    if (typeof value == "boolean")
        return "Bool"
    return "String"
}

// A value of the answer (JSON format, dates in ISO, UTC) by the type of its column: dates as dates, 64-bit integers
// (text in JSON) as numbers when exact, else text
function clickhouseValue(value, type) {
    if (value === null || value === undefined)
        return value
    const base = String(type).replace(/^(?:(?:Nullable|LowCardinality)\()+/, "").replace(/\)+$/, "")
    if (/^Date(Time)?(32|64)?\b/.test(base) && typeof value == "string") {
        const date = new Date(/^\d{4}-\d{2}-\d{2}$/.test(value) ? value + "T00:00:00Z" : value)
        return Number.isNaN(date.getTime()) ? value : date
    }
    if (/^U?Int(64|128|256)$/.test(base) && typeof value == "string" && /^-?\d+$/.test(value)) {
        const number = Number(value)
        return Number.isSafeInteger(number) ? number : value
    }
    return value
}

async function openClickhouse(connection, kind) {
    const { createClient } = driver("@clickhouse/client")
    const { host, port, database, user, password, ssl, options } = connection
    const client = createClient({
        url: `${ssl ? "https" : "http"}://${host}:${port || (ssl ? 8443 : sqlClients[kind].defaultPort)}`,
        username: user || "default", password: password || "", database,
        clickhouse_settings: { date_time_output_format: "iso", output_format_json_quote_64bit_integers: 1 },
        ...(options || {})
    })
    const run = async (sql, params) => {
        const query_params = {}
        const query = sql.replace(/\{p(\d+):\?\}/g, (_, n) => {
            const value = params[Number(n) - 1]
            query_params["p" + n] = value
            return `{p${n}:${clickhouseType(value)}}`
        })
        return (await client.query({ query, query_params, format: "JSON" })).json()
    }
    return {
        async query(sql, params = []) {
            const { meta = [], data = [] } = await run(sql, params)
            const types = Object.fromEntries(meta.map(column => [column.name, column.type]))
            return data.map(row => Object.fromEntries(Object.entries(row).map(([name, value]) => [name, clickhouseValue(value, types[name])])))
        },
        async columns(sql) {
            return ((await run(sql, [])).meta || []).map(column => column.name)
        },
        close: () => client.close()
    }
}

const sqlClients = {
    // the type of each param is written by query(), from its value
    clickhouse: { driver: "@clickhouse/client", open: openClickhouse, placeholder: i => `{p${i}:?}`, page: offsetLimit, defaultPort: 8123, quote: doubleQuoted, text: c => `toString(${c})`, backslashLike: true }
}

module.exports = {
    apiVersion: 1,
    id: "clickhouse",
    name: "ClickHouse",
    description: "ClickHouse through its HTTP interface, with the @clickhouse/client driver of the suite.",
    sqlClients,
    helpers: { clickhouseType, clickhouseValue }
}
