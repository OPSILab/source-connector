// Plugin prometheus: The series of a PromQL query over the last range of time (Prometheus, Thanos, Mimir, VictoriaMetrics).
// A table of the SQL connector that is not SQL (utils/sqlClients.js, read through pages(); the interface of the
// plugins: utils/plugins.js; what the tables share: utils/tableSources.js). The same folder is in the Source-Connector
// and the Query-Engine. Removing it: delete plugins/prometheus in both.
//
//   prometheus    the series of a PromQL query (entry.query) over the last entry.range (default 1h, up to now), one
//                 point every entry.step (default range / 1000, at least 15s: under the 11000 points of a series),
//                 through its HTTP API (/api/v1/query_range; Thanos, Mimir, VictoriaMetrics have the same). A row per
//                 point: the labels of the series (__name__ too), timestamp (a date), value (a number; NaN and +Inf /
//                 -Inf as text), or histogram for a native histogram.

const { seconds, serverUrl, seriesRequest, seriesRows, timeWindow, MAX_POINTS, withPosition } = require("../../utils/tableSources")

// Prometheus. Incremental: the points every `step` from the one after the last read; the position is the time of
// the last point asked (with or without data), in seconds
function openPrometheus(connection) {
    const base = serverUrl(connection, 9090)
    return {
        async *pages(entry, size, options = {}) {
            const { end, step, begin } = timeWindow(entry, options)
            let start = options.after !== undefined && options.after !== null ? Number(options.after) + step : begin
            while (start <= end) {
                const last = start + Math.min(Math.floor((end - start) / step), MAX_POINTS - 1) * step
                const data = await seriesRequest("Prometheus", "post", base + "/api/v1/query_range",
                    { query: entry.query, start: start.toFixed(3), end: last.toFixed(3), step }, connection)
                const rows = seriesRows(data)
                for (let i = 0; i < rows.length; i += size)
                    yield i + size >= rows.length && options.incremental ? withPosition(rows.slice(i, i + size), last.toFixed(3)) : rows.slice(i, i + size)
                if (!rows.length && options.incremental)
                    yield withPosition([], last.toFixed(3))
                start = last + step
            }
        },
        close: async () => { }
    }
}

const tableClients = {
    prometheus: { open: connection => openPrometheus(connection || {}), series: true, language: "PromQL", defaultPort: 9090, needs: ["host"] }
}

module.exports = {
    apiVersion: 1,
    id: "prometheus",
    name: "Prometheus",
    description: "The series of a PromQL query over the last range of time (Prometheus, Thanos, Mimir, VictoriaMetrics).",
    tableClients
}
