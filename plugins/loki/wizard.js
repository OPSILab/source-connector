// Plugin loki: what the guided setup asks for it (setup/ui/fields.js builds the editor of the SQL tables with it;
// setup/server.js serves the wizard.js of every plugin as /plugins.js). A browser script: SETUP_PLUGIN(id, make), make
// gets the helpers of the wizard (L: a text in Italian and English; is: a condition on the client of the entry).
// The flags of a database: rows (a table that is not SQL), lake / series (their common fields), noHost, ssl, database:
// false (no database field: its own instead), credentials: false (no user / password), optionalDriver (Install the
// driver), hostHelp; its own fields with place: where | access | table | series (where they go in the form).

SETUP_PLUGIN("loki", ({ L, is }) => ({
    sqlClients: [
        { value: "loki", label: "Loki: log (LogQL)", rank: 250, rows: true, series: true, hostHelp: L("Loki: 3100 (anche un indirizzo intero)", "Loki: 3100 (a whole address too)") }
    ],
    fields: [
        { place: "series", id: "limit", path: ["limit"], type: "number", label: L("Righe di log per richiesta (facoltativo)", "Log lines per request (optional)"), when: is("loki"),
            help: L("Vuoto: la dimensione del batch; al massimo quello che accetta Loki (max_entries_limit_per_query, di solito 5000). Tutte le righe del periodo vengono lette, una richiesta dopo l'altra", "Empty: the batch size; at most what Loki allows (max_entries_limit_per_query, usually 5000). All the lines of the period are read, one request after the other") }
    ]
}))
