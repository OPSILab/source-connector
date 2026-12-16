// Plugin prometheus: what the guided setup asks for it (setup/ui/fields.js builds the editor of the SQL tables with it;
// setup/server.js serves the wizard.js of every plugin as /plugins.js). A browser script: SETUP_PLUGIN(id, make), make
// gets the helpers of the wizard (L: a text in Italian and English; is: a condition on the client of the entry).
// The flags of a database: rows (a table that is not SQL), lake / series (their common fields), noHost, ssl, database:
// false (no database field: its own instead), credentials: false (no user / password), optionalDriver (Install the
// driver), hostHelp; its own fields with place: where | access | table | series (where they go in the form).

SETUP_PLUGIN("prometheus", ({ L, is }) => ({
    sqlClients: [
        { value: "prometheus", label: "Prometheus: metriche (PromQL)", rank: 240, rows: true, series: true, hostHelp: L("Prometheus: 9090, o il suo indirizzo intero con un percorso, es. https://monitor.example.org/prometheus", "Prometheus: 9090, or its whole address with a path, e.g. https://monitor.example.org/prometheus") }
    ]
}))
