// Plugin elasticsearch: what the guided setup asks for it (setup/ui/fields.js; setup/server.js serves the wizard.js of every
// plugin as /plugins.js). A browser script: SETUP_PLUGIN(id, make), make gets the helpers of the wizard (L: a text in
// Italian and English; both(...path): the same path in both backends; simpleSearchEntry: the field "Searched by the
// Simple search"). connector: its checkbox in Data sources, the editor of its entries (shown when it is on), its
// intervals (tuning: [config, keys]), the checkbox of its Simple search when off by default, the limits of its Simple
// search (all shown only when it is on).

SETUP_PLUGIN("elasticsearch", ({ L, both, simpleSearchEntry }) => {
    const ENTRY = [
        { id: "name", path: ["name"], type: "text", label: L("Nome", "Name") },
        { id: "client", path: ["client"], type: "select", label: L("Prodotto", "Product"), options: [{ value: undefined, label: L("Elasticsearch", "Elasticsearch") }, { value: "opensearch", label: L("OpenSearch", "OpenSearch") }] },
        { id: "url", path: ["connection", "url"], type: "url", required: true, label: L("Indirizzo", "Address"), help: L("Es. https://es.esempio.it:9200", "E.g. https://es.example.org:9200") },
        { id: "user", path: ["connection", "user"], type: "text", label: L("Utente", "User") },
        { id: "password", path: ["connection", "password"], type: "password", label: L("Password", "Password") },
        { id: "apiKey", path: ["connection", "apiKey"], type: "password", label: L("Oppure API key", "Or API key") },
        { id: "index", path: ["index"], type: "text", required: true, label: L("Indice (anche logs-*)", "Index (logs-* too)") },
        { id: "incrementalField", path: ["incrementalField"], type: "text", label: L("Campo incrementale (es. @timestamp)", "Incremental field (e.g. @timestamp)") },
        simpleSearchEntry
    ]
    return {
        connector: {
            id: "elasticsearch", flag: "elasticsearchConnector", rank: 40, short: "Elasticsearch", defaultLabel: "Elasticsearch",
            label: L("Elasticsearch / OpenSearch", "Elasticsearch / OpenSearch"),
            entries: { id: "elasticsearchIndices", type: "entries", label: L("Indici Elasticsearch / OpenSearch", "Elasticsearch / OpenSearch indices"), targets: both("elasticsearchConnectorConfig", "indices"), entry: ENTRY, title: e => e.name || e.index, add: L("Aggiungi un indice", "Add an index") },
            tuning: ["elasticsearchConnectorConfig", ["pollInterval", "batchSize"]],
            search: null,
            limits: []
        }
    }
})
