// Plugin hana: what the guided setup asks for it (setup/ui/fields.js builds the editor of the SQL tables with it;
// setup/server.js serves the wizard.js of every plugin as /plugins.js). A browser script: SETUP_PLUGIN(id, make), make
// gets the helpers of the wizard (L: a text in Italian and English; is: a condition on the client of the entry).
// The flags of a database: rows (a table that is not SQL), lake / series (their common fields), noHost, ssl, database:
// false (no database field: its own instead), credentials: false (no user / password), optionalDriver (Install the
// driver), hostHelp; its own fields with place: where | access | table | series (where they go in the form).

SETUP_PLUGIN("hana", ({ L, is }) => ({
    sqlClients: [
        { value: "hana", label: "SAP HANA", rank: 160, optionalDriver: true, ssl: true, database: false, hostHelp: L("SAP HANA: 30015 (HANA Cloud: 443 con connessione sicura)", "SAP HANA: 30015 (HANA Cloud: 443 with secure connection)") }
    ],
    fields: [
        { place: "where", id: "hanaTenant", path: ["connection", "database"], type: "text", label: L("Database tenant (facoltativo)", "Tenant database (optional)"), when: is("hana"), help: L("Con la porta del database di sistema (3xx13); vuoto: quello della porta. Le tabelle come SCHEMA.TABELLA", "With the port of the system database (3xx13); empty: that of the port. The tables as SCHEMA.TABLE") }
    ]
}))
