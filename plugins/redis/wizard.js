// Plugin redis: what the guided setup asks for it (setup/ui/fields.js; setup/server.js serves the wizard.js of every
// plugin as /plugins.js). A browser script: SETUP_PLUGIN(id, make), make gets the helpers of the wizard (L: a text in
// Italian and English; both(...path): the same path in both backends; simpleSearchEntry: the field "Searched by the
// Simple search"). connector: its checkbox in Data sources, the editor of its entries (shown when it is on), its
// intervals (tuning: [config, keys]), the checkbox of its Simple search when off by default, the limits of its Simple
// search (all shown only when it is on).

SETUP_PLUGIN("redis", ({ L, both, simpleSearchEntry }) => {
    const ENTRY = [
        { id: "name", path: ["name"], type: "text", label: L("Nome", "Name") },
        { id: "host", path: ["connection", "host"], type: "text", required: true, label: L("Host", "Host") },
        { id: "port", path: ["connection", "port"], type: "number", label: L("Porta (vuota: 6379)", "Port (empty: 6379)") },
        { id: "db", path: ["connection", "db"], type: "number", label: L("Database (numero, vuoto: 0)", "Database (number, empty: 0)") },
        { id: "password", path: ["connection", "password"], type: "password", label: L("Password", "Password") },
        { id: "match", path: ["match"], type: "text", label: L("Chiavi (pattern, es. sensor:*)", "Keys (pattern, e.g. sensor:*)"), help: L("Oppure uno stream qui sotto", "Or a stream below") },
        { id: "stream", path: ["stream"], type: "text", label: L("Stream", "Stream") },
        { id: "subscribe", path: ["subscribe"], type: "checkbox", label: L("Stream: in tempo reale", "Stream: as the entries arrive"), when: e => !!e.stream },
        simpleSearchEntry
    ]
    return {
        connector: {
            id: "redis", flag: "redisConnector", rank: 20, short: "Redis", defaultLabel: "Redis",
            label: L("Redis (chiavi e stream)", "Redis (keys and streams)"),
            entries: { id: "redisSources", type: "entries", label: L("Sorgenti Redis", "Redis sources"), targets: both("redisConnectorConfig", "sources"), entry: ENTRY, title: e => e.name || e.match || e.stream, add: L("Aggiungi una sorgente Redis", "Add a Redis source") },
            tuning: ["redisConnectorConfig", ["pollInterval", "batchSize", "retryInterval"]],
            search: null,
            limits: [{ id: "ssMaxRedisKeys", type: "number", label: L("Chiavi lette per pattern Redis", "Keys read per Redis pattern"), targets: [["qe", "simpleSearchOptions", "maxRedisKeys"]], advanced: true },
                { id: "ssMaxStreamEntries", type: "number", label: L("Ultime voci lette per stream Redis", "Latest entries read per Redis stream"), targets: [["qe", "simpleSearchOptions", "maxStreamEntries"]], advanced: true }]
        }
    }
})
