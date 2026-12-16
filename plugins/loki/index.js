// Plugin loki: The log lines (or the series of a metric query) of a LogQL query over the last range of time.
// A table of the SQL connector that is not SQL (utils/sqlClients.js, read through pages(); the interface of the
// plugins: utils/plugins.js; what the tables share: utils/tableSources.js). The same folder is in the Source-Connector
// and the Query-Engine. Removing it: delete plugins/loki in both.
//
//   loki          the lines of a LogQL query (entry.query) over the last entry.range (default 1h), oldest first, read
//                 in requests of entry.limit lines (default the page size; Loki allows 5000 by default,
//                 max_entries_limit_per_query) through /loki/api/v1/query_range: a row per line with the labels of
//                 its stream, timestamp (a date), timestampNs (the nanoseconds, text) and line (metadata: its
//                 structured metadata, when Loki sends it apart). A metric query (rate(...), count_over_time...): its
//                 series, as Prometheus (entry.step).
//                 Both: connection.host the server (port 9090 / 3100 by default, ssl: https) or its whole address with
//                 a path (https://monitor.example.org/prometheus); user / password: basic auth; token: a bearer token;
//                 tenant: the X-Scope-OrgID header (Loki, Mimir, Cortex with more tenants); options.headers: others.
//                 A label named as one of those columns is kept as label_<name>.
//                 entry.lag: the end of the time read is now minus lag (data that comes late). Incremental
//                 (entry.incremental, pages(entry, size, { incremental: true, after })): from the position of the poll
//                 before (`after`), else from entry.startValue, else the last range; the pages carry page.position
//                 (where the next poll starts: the last point asked, the end of the time of the log lines read; also
//                 on an empty page). Long times are read in more requests (Prometheus 10000 points, Loki a day).

const { seconds, serverUrl, seriesRequest, seriesRows, timeWindow, LOKI_CHUNK, MAX_POINTS, withPosition } = require("../../utils/tableSources")

// Loki. Log lines: oldest first, in requests of `limit` lines, a day at a time; incremental: from the nanosecond after
// the position (s:<ns>, the end of the time read). A metric query: as Prometheus (m:<seconds>, its last point)
function openLoki(connection) {
    const base = serverUrl(connection, 3100)
    return {
        async *pages(entry, size, options = {}) {
            const { end, step, begin } = timeWindow(entry, options)
            const limit = Number.isInteger(entry.limit) && entry.limit > 0 ? entry.limit : size
            const after = typeof options.after == "string" ? options.after : ""
            const endNs = BigInt(Math.round(end * 1000)) * 1000000n
            const request = (start, stop, extra) => seriesRequest("Loki", "get", base + "/loki/api/v1/query_range",
                { query: entry.query, start: start.toString(), end: stop.toString(), step, ...extra }, connection)
            if (after.startsWith("m:")) {
                yield* metricPages(Number(after.slice(2)) + step)
                return
            }
            const span = BigInt(Math.floor(Math.min(LOKI_CHUNK, step * MAX_POINTS))) * 1000000000n
            let chunk = after.startsWith("s:") ? BigInt(after.slice(2)) + 1n : BigInt(Math.round(begin * 1000)) * 1000000n
            while (chunk < endNs) {
                const chunkEnd = chunk + span < endNs ? chunk + span : endNs
                // the lines of the last nanosecond of a request, asked again from that nanosecond (more lines may have it)
                let start = chunk
                let seen = new Set()
                for (; ;) {
                    const data = await request(start, chunkEnd, { limit, direction: "forward" })
                    if (data.resultType != "streams") {
                        // a metric query: its series, MAX_POINTS points per request
                        yield* metricPages(Number(chunk / 1000000n) / 1000)
                        return
                    }
                    const rows = seriesRows(data).sort((a, b) => (BigInt(a.timestampNs) > BigInt(b.timestampNs)) - (BigInt(a.timestampNs) < BigInt(b.timestampNs)))
                    const key = row => JSON.stringify(row)
                    const fresh = rows.filter(row => !seen.has(key(row)))
                    const more = rows.length >= limit
                    const lastNs = rows.length ? BigInt(rows[rows.length - 1].timestampNs) : 0n
                    // the position: the end of the time read (chunkEnd excluded); mid-chunk the nanosecond before the
                    // last line (its nanosecond is read again: a line there is never lost)
                    const position = "s:" + (more ? lastNs - 1n : chunkEnd - 1n)
                    for (let i = 0; i < fresh.length; i += size)
                        yield i + size >= fresh.length && options.incremental ? withPosition(fresh.slice(i, i + size), position) : fresh.slice(i, i + size)
                    if (!fresh.length && options.incremental)
                        yield withPosition([], position)
                    if (!more)
                        break
                    if (!fresh.length || BigInt(rows[0].timestampNs) === lastNs) {
                        // a whole request of the same nanosecond: on to the next one
                        start = lastNs + 1n
                        seen = new Set()
                    }
                    else {
                        start = lastNs
                        seen = new Set(rows.filter(row => BigInt(row.timestampNs) === lastNs).map(key))
                    }
                }
                chunk = chunkEnd
            }

            // the series of a metric query from `from` (seconds), MAX_POINTS points per request
            async function* metricPages(from) {
                let start = from
                while (start <= end) {
                    const last = start + Math.min(Math.floor((end - start) / step), MAX_POINTS - 1) * step
                    const data = await request(BigInt(Math.round(start * 1000)) * 1000000n, BigInt(Math.round(last * 1000)) * 1000000n)
                    const rows = seriesRows(data)
                    for (let i = 0; i < rows.length; i += size)
                        yield i + size >= rows.length && options.incremental ? withPosition(rows.slice(i, i + size), "m:" + last.toFixed(3)) : rows.slice(i, i + size)
                    if (!rows.length && options.incremental)
                        yield withPosition([], "m:" + last.toFixed(3))
                    start = last + step
                }
            }
        },
        close: async () => { }
    }
}

const tableClients = {
    loki: { open: connection => openLoki(connection || {}), series: true, language: "LogQL", defaultPort: 3100, needs: ["host"] }
}

module.exports = {
    apiVersion: 1,
    id: "loki",
    name: "Loki",
    description: "The log lines (or the series of a metric query) of a LogQL query over the last range of time.",
    tableClients
}
