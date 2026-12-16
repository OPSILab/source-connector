// Plugin exasol: what the guided setup asks for it (setup/ui/fields.js builds the editor of the SQL tables with it;
// setup/server.js serves the wizard.js of every plugin as /plugins.js). A browser script: SETUP_PLUGIN(id, make), make
// gets the helpers of the wizard (L: a text in Italian and English; is: a condition on the client of the entry).
// The flags of a database: rows (a table that is not SQL), lake / series (their common fields), noHost, ssl, database:
// false (no database field: its own instead), credentials: false (no user / password), optionalDriver (Install the
// driver), hostHelp; its own fields with place: where | access | table | series (where they go in the form).

SETUP_PLUGIN("exasol", ({ L, is }) => ({
    sqlClients: [
        { value: "exasol", label: "Exasol", rank: 130, optionalDriver: true, database: false, hostHelp: L("Exasol: anche exa1..3", "Exasol: also exa1..3") }
    ],
    fields: [
        { place: "where", id: "exasolSchema", path: ["connection", "database"], type: "text", label: L("Schema (facoltativo)", "Schema (optional)"), when: is("exasol") }
    ]
}))
