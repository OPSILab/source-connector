// Plugin influxdb: what the guided setup asks for it (setup/ui/fields.js builds the editor of the SQL tables with it;
// setup/server.js serves the wizard.js of every plugin as /plugins.js). A browser script: SETUP_PLUGIN(id, make), make
// gets the helpers of the wizard (L: a text in Italian and English; is: a condition on the client of the entry).
// The flags of a database: rows (a table that is not SQL), lake / series (their common fields), noHost, ssl, database:
// false (no database field: its own instead), credentials: false (no user / password), optionalDriver (Install the
// driver), hostHelp; its own fields with place: where | access | table | series (where they go in the form).

SETUP_PLUGIN("influxdb", ({ L, is }) => ({
    sqlClients: [
        { value: "influxdb", label: "InfluxDB 3 (SQL)", rank: 180, ssl: true, credentials: false, hostHelp: L("InfluxDB 3: 8181", "InfluxDB 3: 8181") }
    ],
    fields: [
        { place: "access", id: "influxToken", path: ["connection", "token"], type: "password", label: L("Token (in sola lettura)", "Token (read only)"), when: is("influxdb"), help: L("Un token del database (Bearer)", "A database token (Bearer)") }
    ]
}))
