// Plugin cassandra: what the guided setup asks for it (setup/ui/fields.js; setup/server.js serves the wizard.js of every
// plugin as /plugins.js). A browser script: SETUP_PLUGIN(id, make), make gets the helpers of the wizard (L: a text in
// Italian and English; both(...path): the same path in both backends; simpleSearchEntry: the field "Searched by the
// Simple search"). connector: its checkbox in Data sources, the editor of its entries (shown when it is on), its
// intervals (tuning: [config, keys]), the checkbox of its Simple search when off by default, the limits of its Simple
// search (all shown only when it is on).

SETUP_PLUGIN("cassandra", ({ L, both, simpleSearchEntry }) => {
    const ENTRY = [
        { id: "name", path: ["name"], type: "text", label: L("Nome", "Name") },
        { id: "host", path: ["connection", "host"], type: "text", required: true, label: L("Host (host:porta)", "Host (host:port)") },
        { id: "localDataCenter", path: ["connection", "localDataCenter"], type: "text", required: true, label: L("Data center locale", "Local data center"), help: L("Es. datacenter1", "E.g. datacenter1") },
        { id: "keyspace", path: ["connection", "keyspace"], type: "text", label: L("Keyspace", "Keyspace") },
        { id: "user", path: ["connection", "user"], type: "text", label: L("Utente", "User") },
        { id: "password", path: ["connection", "password"], type: "password", label: L("Password", "Password") },
        { id: "table", path: ["table"], type: "text", required: true, label: L("Tabella (keyspace.tabella)", "Table (keyspace.table)") },
        simpleSearchEntry
    ]
    return {
        connector: {
            id: "cassandra", flag: "cassandraConnector", rank: 30, short: "Cassandra", defaultLabel: "Cassandra",
            label: L("Cassandra", "Cassandra"),
            entries: { id: "cassandraTables", type: "entries", label: L("Tabelle Cassandra", "Cassandra tables"), targets: both("cassandraConnectorConfig", "tables"), entry: ENTRY, title: e => e.name || e.table, add: L("Aggiungi una tabella", "Add a table") },
            tuning: ["cassandraConnectorConfig", ["pollInterval", "fetchSize"]],
            search: { id: "ssCassandra", type: "checkbox", label: L("Nelle tabelle Cassandra, in diretta (pesante: ogni riga letta e confrontata)", "In the Cassandra tables, live (heavy: every row read and compared)"), targets: [["qe", "simpleSearchOptions", "cassandra"]] },
            limits: [{ id: "ssMaxCassandraRows", type: "number", label: L("Righe lette per tabella Cassandra", "Rows read per Cassandra table"), targets: [["qe", "simpleSearchOptions", "maxCassandraRows"]], advanced: true }]
        }
    }
})
