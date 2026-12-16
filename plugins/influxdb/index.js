// Plugin influxdb: InfluxDB 3 through its SQL API over HTTP (no driver).
// A database of the SQL connector (utils/sqlClients.js; the interface of the plugins: utils/plugins.js). The same
// folder is in the Source-Connector and the Query-Engine. Removing it: delete plugins/influxdb in both.

const { doubleQuoted, offsetLimit, httpBase } = require("../../utils/sqlCommon")

// ---- InfluxDB 3 (its SQL API over HTTP: /api/v3/query_sql, rows as JSON lines)

// The ISO text of its timestamps (UTC, no zone, to the nanosecond) as dates
const influxTime = value => typeof value == "string" && /^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d+)?$/.test(value) ? new Date(value.slice(0, 23) + "Z") : value

async function openInflux(connection, kind) {
    const httpClient = require("../../utils/httpClient")
    const url = httpBase(connection, sqlClients[kind].defaultPort) + "/api/v3/query_sql"
    const headers = { ...(connection.token ? { Authorization: "Bearer " + connection.token } : {}), ...(connection.options?.headers || {}) }
    async function run(sql, params) {
        const named = Object.fromEntries(params.map((value, i) => ["p" + (i + 1), value instanceof Date ? value.toISOString() : value]))
        let text
        try {
            text = (await httpClient.post(url, { db: connection.database, q: sql, format: "jsonl", ...(params.length ? { params: named } : {}) },
                { headers, responseType: "text" })).data
        }
        catch (error) {
            const data = error.response?.data
            throw new Error(`InfluxDB: ${typeof data == "string" && data.trim() ? data.trim().slice(0, 300) : error.message}`)
        }
        return String(text || "").split("\n").filter(line => line.trim()).map(line => {
            const row = JSON.parse(line)
            if ("time" in row)
                row.time = influxTime(row.time)
            return row
        })
    }
    return {
        query: (sql, params = []) => run(sql, params),
        async columns(sql) {
            // no names without rows (and a null is left out of its row): those of the first 100 rows of the same SELECT
            const rows = await run(sql.replace(/ WHERE 1 = 0$/, " LIMIT 100"), [])
            return [...new Set(rows.flatMap(row => Object.keys(row)))]
        },
        close: async () => { }
    }
}

const sqlClients = {
    // its API takes named params only ($p1...), in the WHERE (the only place they are used here)
    influxdb: { open: openInflux, placeholder: i => "$p" + i, page: offsetLimit, defaultPort: 8181, quote: doubleQuoted, text: c => `CAST(${c} AS VARCHAR)` }
}

module.exports = {
    apiVersion: 1,
    id: "influxdb",
    name: "InfluxDB 3",
    description: "InfluxDB 3 through its SQL API over HTTP (no driver).",
    sqlClients,
    helpers: { influxTime }
}
