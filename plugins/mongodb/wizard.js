// Plugin mongodb: what the guided setup asks for it (setup/ui/fields.js; setup/server.js serves the wizard.js of every
// plugin as /plugins.js). A browser script: SETUP_PLUGIN(id, make), make gets the helpers of the wizard (L: a text in
// Italian and English; both(...path): the same path in both backends; simpleSearchEntry: the field "Searched by the
// Simple search"). connector: its checkbox in Data sources, the editor of its entries (shown when it is on), its
// intervals (tuning: [config, keys]), the checkbox of its Simple search when off by default, the limits of its Simple
// search (all shown only when it is on).

SETUP_PLUGIN("mongodb", ({ L, both, simpleSearchEntry }) => {
    const ENTRY = [
        { id: "name", path: ["name"], type: "text", label: L("Nome", "Name") },
        { id: "uri", path: ["connection", "uri"], type: "text", required: true, label: L("Indirizzo MongoDB", "MongoDB address"), help: L("mongodb://utente:password@host:27017/?authSource=admin", "mongodb://user:password@host:27017/?authSource=admin") },
        { id: "database", path: ["database"], type: "text", required: true, label: L("Database", "Database") },
        { id: "collection", path: ["collection"], type: "text", required: true, label: L("Collezione", "Collection") },
        { id: "filter", path: ["filter"], type: "json", label: L("Filtro (JSON, facoltativo)", "Filter (JSON, optional)") },
        { id: "incrementalField", path: ["incrementalField"], type: "text", label: L("Campo incrementale (facoltativo)", "Incremental field (optional)") },
        { id: "subscribe", path: ["subscribe"], type: "checkbox", label: L("Segui i cambiamenti in tempo reale (serve un replica set)", "Follow the changes as they happen (needs a replica set)") },
        simpleSearchEntry
    ]
    return {
        connector: {
            id: "mongodb", flag: "mongodbConnector", rank: 10, short: "MongoDB", defaultLabel: "MongoDB",
            label: L("Altri server MongoDB", "Other MongoDB servers"),
            entries: { id: "mongodbSources", type: "entries", label: L("Collezioni MongoDB", "MongoDB collections"), targets: both("mongodbConnectorConfig", "sources"), entry: ENTRY, title: e => e.name || e.collection, add: L("Aggiungi una collezione", "Add a collection") },
            tuning: ["mongodbConnectorConfig", ["pollInterval", "batchSize", "retryInterval"]],
            search: { id: "ssMongodb", type: "checkbox", label: L("Negli altri server MongoDB, in diretta (i documenti letti e confrontati)", "In the other MongoDB servers, live (the documents read and compared)"), targets: [["qe", "simpleSearchOptions", "mongodb"]] },
            limits: [{ id: "ssMaxMongoDocs", type: "number", label: L("Documenti letti per sorgente MongoDB", "Documents read per MongoDB source"), targets: [["qe", "simpleSearchOptions", "maxMongoDocs"]], advanced: true }]
        }
    }
})
