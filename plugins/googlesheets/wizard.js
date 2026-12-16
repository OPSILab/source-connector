// Plugin googlesheets: what the guided setup asks for it (setup/ui/fields.js builds the editor of the SQL tables with it;
// setup/server.js serves the wizard.js of every plugin as /plugins.js). A browser script: SETUP_PLUGIN(id, make), make
// gets the helpers of the wizard (L: a text in Italian and English; is: a condition on the client of the entry).
// The flags of a database: rows (a table that is not SQL), lake / series (their common fields), noHost, ssl, database:
// false (no database field: its own instead), credentials: false (no user / password), optionalDriver (Install the
// driver), hostHelp; its own fields with place: where | access | table | series (where they go in the form).

SETUP_PLUGIN("googlesheets", ({ L, is }) => ({
    sqlClients: [
        { value: "googlesheets", label: "Google Sheets", rank: 190, noHost: true, rows: true }
    ],
    fields: [
        { place: "where", id: "spreadsheet", path: ["connection", "database"], type: "text", required: true, label: L("Id del foglio di calcolo", "Spreadsheet id"), when: is("googlesheets"), help: L("Nel suo indirizzo: docs.google.com/spreadsheets/d/<id>/", "In its address: docs.google.com/spreadsheets/d/<id>/") },
        { place: "access", id: "apiKey", path: ["connection", "apiKey"], type: "password", label: L("Chiave API (per un foglio visibile a chi ha il link)", "API key (for a sheet anyone with the link can see)"), when: is("googlesheets") },
        { place: "access", id: "credentials", path: ["connection", "options", "credentials"], type: "json", label: L("Oppure un service account (il JSON della sua chiave)", "Or a service account (the JSON of its key)"), when: is("googlesheets"),
            help: L("Condividi il foglio con il suo client_email; servono client_email e private_key", "Share the sheet with its client_email; client_email and private_key are needed") },
        { place: "table", id: "sheet", path: ["table"], type: "text", required: true, label: L("Foglio", "Sheet"), when: is("googlesheets"), help: L("Il nome del foglio, es. Foglio1, o un intervallo, es. Foglio1!A1:F; la prima riga sono i nomi delle colonne", "The name of the sheet, e.g. Sheet1, or a range, e.g. Sheet1!A1:F; the first row holds the names of the columns") }
    ]
}))
