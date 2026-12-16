// Plugin ignite: what the guided setup asks for it (setup/ui/fields.js builds the editor of the SQL tables with it;
// setup/server.js serves the wizard.js of every plugin as /plugins.js). A browser script: SETUP_PLUGIN(id, make), make
// gets the helpers of the wizard (L: a text in Italian and English; is: a condition on the client of the entry).
// The flags of a database: rows (a table that is not SQL), lake / series (their common fields), noHost, ssl, database:
// false (no database field: its own instead), credentials: false (no user / password), optionalDriver (Install the
// driver), hostHelp; its own fields with place: where | access | table | series (where they go in the form).

SETUP_PLUGIN("ignite", ({ L, is }) => ({
    sqlClients: [
        { value: "ignite", label: "Apache Ignite", rank: 140, optionalDriver: true, database: false }
    ],
    fields: [
        { place: "where", id: "igniteSchema", path: ["connection", "database"], type: "text", label: L("Schema (facoltativo)", "Schema (optional)"), when: is("ignite"), help: L("Ignite: vuoto PUBLIC", "Ignite: empty PUBLIC") },
        { place: "table", id: "cache", path: ["connection", "options", "cache"], type: "text", label: L("Cache per le query (facoltativa)", "Cache for the queries (optional)"), when: is("ignite"), help: L("Vuoto: quella della tabella (SQL_<SCHEMA>_<TABELLA>); necessaria con una query", "Empty: that of the table (SQL_<SCHEMA>_<TABLE>); needed with a query") }
    ]
}))
