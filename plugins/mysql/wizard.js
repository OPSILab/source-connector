// Plugin mysql: what the guided setup asks for it (setup/ui/fields.js builds the editor of the SQL tables with it;
// setup/server.js serves the wizard.js of every plugin as /plugins.js). A browser script: SETUP_PLUGIN(id, make), make
// gets the helpers of the wizard (L: a text in Italian and English; is: a condition on the client of the entry).
// The flags of a database: rows (a table that is not SQL), lake / series (their common fields), noHost, ssl, database:
// false (no database field: its own instead), credentials: false (no user / password), optionalDriver (Install the
// driver), hostHelp; its own fields with place: where | access | table | series (where they go in the form).

SETUP_PLUGIN("mysql", ({ L, is }) => ({
    sqlClients: [
        { value: "mysql", label: "MySQL", rank: 20 },
        { value: "mariadb", label: "MariaDB", rank: 30 },
        { value: "singlestore", label: "SingleStore", rank: 40 }
    ]
}))
