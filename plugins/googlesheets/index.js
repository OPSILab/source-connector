// Plugin googlesheets: A sheet of a Google spreadsheet (Google Sheets API v4).
// A table of the SQL connector that is not SQL (utils/sqlClients.js, read through pages(); the interface of the
// plugins: utils/plugins.js; what the tables share: utils/tableSources.js). The same folder is in the Source-Connector
// and the Query-Engine. Removing it: delete plugins/googlesheets in both.
//
//   googlesheets  a sheet of a Google spreadsheet (Google Sheets API v4): connection.database the id of the spreadsheet
//                 (in its url: /spreadsheets/d/<id>/), table the sheet ("Sheet1") or a range ("Sheet1!A1:F"); the first
//                 row holds the names of the columns, every other row is a document. Access: connection.apiKey (a sheet
//                 that anyone with the link can see), or a service account the sheet is shared with:
//                 connection.options.credentials ({ client_email, private_key }) or options.keyFilename (its JSON key).
//                 connection.host: another address of the API (default https://sheets.googleapis.com).

const fs = require("fs")
const crypto = require("crypto")
const { inPages } = require("../../utils/tableSources")

// ---- Google Sheets

const SHEETS_SCOPE = "https://www.googleapis.com/auth/spreadsheets.readonly"
const base64url = data => Buffer.from(data).toString("base64").replace(/=+$/, "").replace(/\+/g, "-").replace(/\//g, "_")

// A token of a service account (OAuth 2.0 JWT bearer)
async function serviceAccountToken(credentials, tokenUrl) {
    const httpClient = require("../../utils/httpClient")
    const now = Math.floor(Date.now() / 1000)
    const unsigned = base64url(JSON.stringify({ alg: "RS256", typ: "JWT" })) + "." +
        base64url(JSON.stringify({ iss: credentials.client_email, scope: SHEETS_SCOPE, aud: tokenUrl, iat: now, exp: now + 3600 }))
    const signature = crypto.createSign("RSA-SHA256").update(unsigned).sign(credentials.private_key)
    const form = new URLSearchParams({ grant_type: "urn:ietf:params:oauth:grant-type:jwt-bearer", assertion: unsigned + "." + base64url(signature) })
    const token = (await httpClient.post(tokenUrl, form)).data?.access_token
    if (!token)
        throw new Error("Google Sheets: no token for the service account")
    return token
}

// The letters of a column (0 -> A, 26 -> AA): the name of a column without a header
const columnLetters = index => (index >= 26 ? columnLetters(Math.floor(index / 26) - 1) : "") + String.fromCharCode(65 + index % 26)

// The rows of the values of a sheet: the first row the names of the columns (empty: the letter, twice: name_2)
function sheetRows(values) {
    const [header = [], ...rows] = Array.isArray(values) ? values : []
    const names = []
    const width = Math.max(header.length, ...rows.map(row => row.length))
    for (let i = 0; i < width; i++) {
        let name = header[i] === undefined || header[i] === null || String(header[i]).trim() === "" ? columnLetters(i) : String(header[i]).trim()
        for (let n = 2; names.includes(name); n++)
            name = `${String(header[i] ?? columnLetters(i)).trim() || columnLetters(i)}_${n}`
        names.push(name)
    }
    return rows
        .filter(row => row.some(cell => cell !== "" && cell !== null && cell !== undefined))
        .map(row => Object.fromEntries(names.map((name, i) => [name, row[i]]).filter(([, value]) => value !== "" && value !== undefined)))
}

function openSheets(connection) {
    const httpClient = require("../../utils/httpClient")
    const options = connection.options || {}
    const base = String(connection.host || "https://sheets.googleapis.com").replace(/\/+$/, "")
    let credentials = options.credentials
    if (!credentials && options.keyFilename)
        credentials = JSON.parse(fs.readFileSync(options.keyFilename, "utf8"))
    let token
    async function values(spreadsheet, range) {
        const params = new URLSearchParams({ valueRenderOption: "UNFORMATTED_VALUE", dateTimeRenderOption: "FORMATTED_STRING", majorDimension: "ROWS" })
        const headers = {}
        if (credentials) {
            token = token || await serviceAccountToken(credentials, options.tokenUrl || "https://oauth2.googleapis.com/token")
            headers.Authorization = "Bearer " + token
        }
        else if (connection.apiKey)
            params.set("key", connection.apiKey)
        const url = `${base}/v4/spreadsheets/${encodeURIComponent(spreadsheet)}/values/${encodeURIComponent(range)}?${params}`
        return (await httpClient.get(url, { headers })).data?.values || []
    }
    return {
        async *pages(entry, size) {
            yield* inPages([sheetRows(await values(connection.database, entry.table))], size)
        },
        close: async () => { }
    }
}

const tableClients = {
    googlesheets: { open: connection => openSheets(connection || {}), needs: ["database"], databaseHint: "the id of the spreadsheet", tableHint: "the name of the sheet, or a range: Sheet1!A1:F" }
}

module.exports = {
    apiVersion: 1,
    id: "googlesheets",
    name: "Google Sheets",
    description: "A sheet of a Google spreadsheet (Google Sheets API v4).",
    tableClients,
    helpers: { sheetRows, columnLetters }
}
