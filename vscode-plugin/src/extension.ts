// SPDX-FileCopyrightText: 2024 blinry <mail@blinry.org>
// SPDX-FileCopyrightText: 2024 zormit <nt4u@kpvn.de>
//
// SPDX-License-Identifier: AGPL-3.0-or-later

import * as vscode from "vscode"
import * as cp from "child_process"
import * as rpc from "vscode-jsonrpc/node"
import * as path from "path"
import * as fs from "fs"
import {createHash, randomUUID} from "node:crypto"
import {Mutex} from "async-mutex"

import {setCursor, getCursorInfo, drawCursors} from "./cursor"

function findMarkerDirectory(dir: string, marker: string) {
    if (fs.existsSync(path.join(dir, marker))) {
        return dir
    }

    const parentDir = path.resolve(dir, "..")

    // If we are at the root directory, stop the recursion.
    if (parentDir === dir) {
        return null
    }

    return findMarkerDirectory(parentDir, marker)
}

interface Position {
    line: number
    character: number
}

interface Range {
    start: Position
    end: Position
}

interface Delta {
    range: Range
    replacement: string
}

interface Edit {
    uri: string
    revision: number
    delta: Delta[]
    operationId?: string
    baseHash?: string
    diskReload?: boolean
    saveEmpty?: boolean
}

interface Cursor {
    uri: string
    ranges: Range[]
}

interface CursorFromDaemon {
    userid: string
    name?: string
    uri: string
    ranges: Range[]
}

class Revision {
    daemon = 0
    editor = 0
}

interface Configuration {
    cmd: string[]
    rootMarkers: string[]
}

interface DocumentOTState {
    document: vscode.TextDocument
    revision: Revision
    content: string[]
    text: string
    version: number
    opening?: Promise<void>
    acknowledged?: Promise<boolean>
    pending?: Edit[]
    closing?: boolean
    lastRequest?: string
}

class Client {
    name: string
    ot_states: {[uri: string]: DocumentOTState} = {}
    process: cp.ChildProcess
    connection: rpc.MessageConnection
    directory: string

    constructor(name: string, cmd: string[], directory: string) {
        this.name = name
        this.directory = directory

        this.process = cp.spawn(cmd[0], cmd.slice(1), {cwd: directory})

        this.process.on("error", (err) => {
            vscode.window.showErrorMessage(
                `Failed to start Teamtype client. Maybe the command is not in your PATH?: ${err.message}`,
            )
        })

        this.process.on("exit", () => {
            vscode.window.showErrorMessage(
                `Connection to Teamtype daemon in '${directory}' lost or failed to initiate. Maybe there's no daemon running there?`,
            )
        })

        if (!this.process.stdout || !this.process.stdin) {
            die("Failed to spawn Teamtype client (no stdin/stdout)")
        }

        this.connection = rpc.createMessageConnection(
            new rpc.StreamMessageReader(this.process.stdout),
            new rpc.StreamMessageWriter(this.process.stdin),
        )

        this.connection.onNotification("edit", (edit) => processEditFromDaemon(this, edit))
        this.connection.onNotification("saveEmpty", async ({uri, operationId}) => {
            const state = this.ot_states[uri]
            if (!state || state.lastRequest !== operationId || state.closing) return
            const doc = state.document
            if (doc.isClosed || doc.version !== state.version || doc.getText() !== "") return
            try {
                if (!await doc.save()) vscode.window.showErrorMessage(`Teamtype could not save ${uri}`)
            } catch (e) {vscode.window.showErrorMessage(`Teamtype save failed: ${e}`)}
        })
        this.connection.onNotification("cursor", processCursorFromDaemon)

        // Start the connection
        this.connection.listen()
    }
}

let configurations: {[key: string]: Configuration} = {}
let clients: Client[] = []

let t0 = Date.now()
// An open request or an applyEdit in one file must not delay another file.
// Reopening the same URI still has to wait for the old close request.
const mutexes = new Map<string, Mutex>()
function mutexFor(uri: string): Mutex {
    let lock = mutexes.get(uri)
    if (!lock) {
        lock = new Mutex()
        mutexes.set(uri, lock)
    }
    return lock
}
// Only events from this buffer belong to its pending workspace.applyEdit.
type Snapshot = {version: number; text: string; changes: readonly vscode.TextDocumentContentChangeEvent[]; reload: boolean}
const applying = new WeakMap<vscode.TextDocument, Snapshot[]>()

const openType = new rpc.RequestType<{uri: string; content: string}, string, void>("open")
const closeType = new rpc.RequestType<{uri: string}, string, void>("close")
const editType = new rpc.RequestType<Edit, string, void>("edit")
const cursorType = new rpc.NotificationType<Cursor>("cursor")

function uriToFname(uri: string): string {
    const prefix = "file://"
    if (!uri.startsWith(prefix)) {
        console.error(`expected URI prefix for '${uri}'`)
    }
    return uri.slice(prefix.length)
}

// helpful: https://stackoverflow.com/a/54369605
function UTF16CodeUnitOffsetToCharOffset(utf16CodeUnitOffset: number, content: string): number {
    if (utf16CodeUnitOffset > content.length) {
        throw new Error(
            `Could not convert UTF-16 code unit offset ${utf16CodeUnitOffset} to char offset in string '${content}'`,
        )
    }
    return [...content.slice(0, utf16CodeUnitOffset)].length
}

function charOffsetToUTF16CodeUnitOffset(charOffset: number, content: string): number {
    let utf16Offset = 0
    let chars = [...content]
    if (charOffset > chars.length) {
        throw new Error(`Could not convert char offset ${charOffset} to UTF-16 code unit offset in string '${content}'`)
    }
    for (const char of [...content].slice(0, charOffset)) {
        utf16Offset += char.length
    }
    return utf16Offset
}

function vsCodeRangeToTeamtypeRange(content: string[], range: vscode.Range): Range {
    return {
        start: vsCodePositionToTeamtypePosition(content, range.start),
        end: vsCodePositionToTeamtypePosition(content, range.end),
    }
}

function vsCodePositionToTeamtypePosition(content: string[], position: vscode.Position): Position {
    let lineText = content[position.line]
    return {
        line: position.line,
        character: UTF16CodeUnitOffsetToCharOffset(position.character, lineText),
    }
}

function teamtypePositionToVSCodePosition(document: vscode.TextDocument, position: Position): vscode.Position {
    let lineText = document.lineAt(position.line).text
    return new vscode.Position(position.line, charOffsetToUTF16CodeUnitOffset(position.character, lineText))
}

function teamtypeRangeToVSCodeRange(document: vscode.TextDocument, range: Range): vscode.Range {
    return new vscode.Range(
        teamtypePositionToVSCodePosition(document, range.start),
        teamtypePositionToVSCodePosition(document, range.end),
    )
}

function teamtypeDeltasToVSCodeTextEdits(document: vscode.TextDocument, deltas: Delta[]): vscode.TextEdit[] {
    return deltas.map((delta) => {
        let range = teamtypeRangeToVSCodeRange(document, delta.range)
        return vscode.TextEdit.replace(range, delta.replacement)
    })
}

function vsCodeRangeToSelection(range: vscode.Range): vscode.Selection {
    let anchor = range.start
    let active = range.end
    return new vscode.Selection(anchor, active)
}

function openCurrentTextDocuments() {
    vscode.workspace.textDocuments.map(processUserOpen)
}

function documentForUri(uri: string): vscode.TextDocument | undefined {
    return vscode.workspace.textDocuments.find((doc) => doc.uri.toString() === uri)
}

// Apply given TextEdits to content of the TextDocument, and return the resulting content.
export function contentAfterEdits(document: vscode.TextDocument, edits: vscode.TextEdit[]): string {
    let result = document.getText()

    // Precompute offsets (from the original document) and keep original index
    const editsWithOffsets = edits.map((e, i) => ({
        start: document.offsetAt(e.range.start),
        end: document.offsetAt(e.range.end),
        newText: e.newText,
    }))

    // Sort by start offset descendingly.
    // If they are equal (and thus, falsy), sort by end offset descendingly.
    // Reason: If two edits are "replace character 0-0 with xxx" and "replace character 0-1 with nothing",
    // they don't overlap, but the intended resulting edit should NOT remove the first x of xxx, it should
    // remove a character from the original content.
    editsWithOffsets.sort((a, b) => b.start - a.start || b.end - a.end)

    for (const edit of editsWithOffsets) {
        result = result.slice(0, edit.start) + edit.newText + result.slice(edit.end)
    }

    return result
}

async function processEditFromDaemon(client: Client, edit: Edit) {
    const state = client.ot_states[edit.uri]
    if (!state) return
    try {
        await mutexFor(edit.uri).runExclusive(async () => {
            await state.opening
            if (client.ot_states[edit.uri] !== state || state.closing) return
            const revision = state.revision
            if (edit.revision !== revision.editor) {
                debug(`Received edit for revision ${edit.revision} (!= ${revision.editor}), ignoring`)
                return
            }

            debug(`Received edit ${edit.revision}`)

            const uri = edit.uri

            const document = documentForUri(uri)
            if (document && document === state.document) {
                // A queued user event has already changed this buffer. The OT
                // server will resend its operation against the new revision.
                if (document.version !== state.version) return
                if (!edit.delta.length) {
                    revision.daemon += 1
                    return
                }
                let textEdits = teamtypeDeltasToVSCodeTextEdits(document, edit.delta)
                const expected = contentAfterEdits(document, textEdits)
                const captured: Snapshot[] = []
                applying.set(document, captured)
                let worked = false
                try {
                    const workspaceEdit = new vscode.WorkspaceEdit()
                    workspaceEdit.set(document.uri, textEdits)
                    worked = await vscode.workspace.applyEdit(workspaceEdit)
                } finally {
                    applying.delete(document)
                    if (client.ot_states[uri]?.revision === revision) {
                        if (worked && (document.version > state.version || document.getText() === expected)) {
                            revision.daemon += 1
                            // The remote operation is already in the daemon. A split
                            // notification or concurrent typing may change the result.
                            state.version = document.version
                            state.text = expected
                            state.content = expected.split(/\r?\n/)
                            const actual = document.getText()
                            if (actual !== expected) sendResidual(client, uri, expected, actual)
                            saveAcknowledged(client, document, state)
                        } else if (captured.length) {
                            // The rejected edit was never installed. These are local events.
                            for (const change of captured) sendLocal(client, document, change)
                        } else {
                            sendDelta(client, uri, [])
                        }
                    }
                }
            } else {
                throw new Error(`No document for URI ${uri}, why is the daemon sending me this?`)
            }
        })
    } catch (e) {
        vscode.window.showErrorMessage(`Error while processing edit from Teamtype daemon: ${e}`)
    }
}

async function processCursorFromDaemon(cursor: CursorFromDaemon) {
    let uri = cursor.uri

    const document = documentForUri(uri)

    try {
        let selections: vscode.DecorationOptions[] = []
        if (document) {
            selections = cursor.ranges
                .map((r) => teamtypeRangeToVSCodeRange(document, r))
                .map(vsCodeRangeToSelection)
                .map((s) => {
                    return {
                        range: s,
                        hoverMessage: cursor.name,
                    }
                })
        }
        setCursor(cursor.userid, cursor.name || "anonymous", vscode.Uri.parse(uri), selections)
    } catch {
        // If we couldn't convert teamtypeRangeToVSCodeRange, it's probably because
        // we received the cursor message before integrating the edits, typing at the end of a line.
        // In practice, this isn't a problem, as the cursor decoration is pushed to the back automatically.
        // TODO: Make the teamtypeRangeToVSCodeRange function still return a proper range?
    }
}

function findOrCreateClient(name: string, directory: string): Client {
    // We re-use clients for configs with the same name and directory.
    for (let client of clients) {
        if (client.name === name && client.directory === directory) {
            return client
        }
    }

    // Otherwise, we create a new config and add it to the list of clients.
    let configuration = configurations[name]
    let client = new Client(name, configuration.cmd, directory)
    clients.push(client)
    return client
}

function activateConfigForTextDocument(name: string, document: vscode.TextDocument, directory: string) {
    let client = findOrCreateClient(name, directory)

    const uri = document.uri.toString()
    debug("OPEN " + decodeURI(uri))
    const content = document.getText()
    const previous = client.ot_states[uri]
    if (previous && !previous.closing) return
    // Keep the open-time snapshot. Typing while open is in flight belongs
    // to the following editor revisions, not to the initial document.
    const state: DocumentOTState = {document, revision: new Revision(), content: getLines(document), text: content, version: document.version}
    if (previous) {
        // Queue the snapshot taken at reopen, even if the old close is still
        // blocked on an earlier open. Later typing is queued behind this task.
        void mutexFor(uri).runExclusive(() => beginOpen(client, uri, state))
    } else {
        beginOpen(client, uri, state)
    }
}

function beginOpen(client: Client, uri: string, state: DocumentOTState) {
    client.ot_states[uri] = state
    state.opening = client.connection
        .sendRequest(openType, {uri, content:state.text})
        .then(() => {state.opening = undefined})
        .catch((e) => {
            if (client.ot_states[uri] === state) delete client.ot_states[uri]
            if (!String(e).includes("is ignored")) vscode.window.showErrorMessage(`Teamtype could not open ${uri}. Changes are not syncing. ${e}`)
        })
}

async function processUserOpen(document: vscode.TextDocument) {
    // Ignore documents using the git: scheme, which is used by VS Code's Git integration.
    if (document.uri.scheme !== "file") {
        return
    }

    for (let name of Object.keys(configurations)) {
        let configuration = configurations[name]
        const filename = document.fileName
        for (let rootMarker of configuration.rootMarkers) {
            const directory = findMarkerDirectory(path.dirname(filename), rootMarker)
            if (directory) {
                activateConfigForTextDocument(name, document, directory)
                break
            }
        }
    }
}

function clientsForDocument(document: vscode.TextDocument): Client[] {
    return clients.filter((client) => clientTracksDocument(client, document))
}

function clientTracksDocument(client: Client, document: vscode.TextDocument): boolean {
    return Object.keys(client.ot_states).includes(document.uri.toString())
}

function processUserClose(document: vscode.TextDocument) {
    for (let client of clientsForDocument(document)) {
        const uri = document.uri.toString()
        if (client.ot_states[uri].document === document) client.ot_states[uri].closing = true
        const lock = mutexFor(uri)
        void lock.runExclusive(async () => {
            const state = client.ot_states[uri]
            if (!state || state.document !== document) return
            await state.opening
            if (client.ot_states[uri] !== state) return
            await state.acknowledged
            delete client.ot_states[uri]
            void client.connection.sendRequest(closeType, {uri}).catch(e => debug(String(e)))
        }).finally(() => {
            if (!lock.isLocked() && mutexes.get(uri) === lock) mutexes.delete(uri)
        })
    }
}

function sendDelta(client: Client, uri: string, delta: Delta[], diskReload = false) {
    const state = client.ot_states[uri]
    const revision = state.revision
    const request = {uri, revision: revision.daemon, delta, operationId: randomUUID(), diskReload, saveEmpty:true,
        baseHash: createHash("sha256").update(state.text).digest("hex")}
    state.lastRequest = request.operationId
    const pending = state.pending ??= []
    pending.push(request)
    const send = async () => {
        // Every later request depends on this exact base. Keep failed requests
        // at the front, including their IDs, until the daemon acknowledges them.
        while (pending.length) {
            const first = pending[0]
            try {
                await client.connection.sendRequest(editType, first)
            } catch (e) {
                vscode.window.showErrorMessage(`Error while sending edit to Teamtype daemon: ${e}`)
                try {
                    await client.connection.sendRequest(editType, first)
                } catch {
                    return false
                }
            }
            pending.shift()
            if (first === request) break
        }
        return true
    }
    state.acknowledged = state.acknowledged ? state.acknowledged.then(send) : send()
    revision.editor += 1
}

function saveAcknowledged(client: Client, document: vscode.TextDocument, state: DocumentOTState) {
    const version = state.version
    const uri = document.uri.toString()
    void (state.acknowledged ?? Promise.resolve(true)).then(async ok => {
        if (!ok || document.isClosed || client.ot_states[uri] !== state || document.version !== version) return
        if (document.isDirty === false || !state.text) return
        if (!await document.save()) vscode.window.showErrorMessage(`Teamtype could not save ${uri}`)
    }).catch(e => vscode.window.showErrorMessage(`Teamtype save failed: ${e}`))
}

function sendLocal(client: Client, document: vscode.TextDocument, change: Snapshot) {
    const uri = document.uri.toString()
    const state = client.ot_states[uri]
    if (change.version <= state.version) return
    if (change.reload || change.version !== state.version + 1) {
        sendResidual(client, uri, state.text, change.text, change.reload)
    } else {
        // VS Code supplies multi-cursor ranges in descending offset order.
        for (const edit of change.changes) {
            sendDelta(client, uri, [vsCodeChangeToTeamtypeDelta(state.content, edit)])
            if (change.changes.length > 1) {
                state.text = state.text.slice(0, edit.rangeOffset) + edit.text + state.text.slice(edit.rangeOffset + edit.rangeLength)
            }
        }
    }
    state.version = change.version
    state.text = change.text
    state.content = change.text.split(/\r?\n/)
    saveAcknowledged(client, document, state)
}

function sendResidual(client: Client, uri: string, before: string, after: string, reload = false) {
    const a = Array.from(before)
    const b = Array.from(after)
    let start = 0
    while (start < a.length && a[start] === b[start]) start++
    let end = a.length, next = b.length
    while (end > start && next > start && a[end - 1] === b[next - 1]) {end--; next--}
    const position = (n: number) => {
        const lines = a.slice(0, n).join("").split("\n")
        return {line: lines.length - 1, character: Array.from(lines[lines.length - 1]).length}
    }
    if (start !== end || start !== next) {
        sendDelta(client, uri, [{range: {start: position(start), end: position(end)}, replacement: b.slice(start, next).join("")}], reload)
    }
    client.ot_states[uri].text = after
    client.ot_states[uri].content = after.split(/\r?\n/)
}

function processUserEdit(event: vscode.TextDocumentChangeEvent) {
    if (!event.contentChanges.length) return
    const document = event.document
    const active = clientsForDocument(document)
    if (!active.length) return
    const text = document.getText()
    // VS Code can report the first keystroke before flipping isDirty. Only
    // treat a clean event as a potential reload if the disk already matches.
    let reload = false
    if (!applying.has(document) && document.isDirty === false && event.reason === undefined && document.uri.scheme === "file") {
        try {
            reload = fs.readFileSync(document.fileName, "utf8") === text
        } catch { /* A missing file is not a reload. */ }
    }
    const change = {version: document.version, text, changes: event.contentChanges, reload}
    const pending = applying.get(document)
    if (pending) {
        pending.push(change)
        return
    }
    for (const client of active) {
        mutexFor(document.uri.toString()).runExclusive(async () => {
            const state = client.ot_states[document.uri.toString()]
            if (!state || state.document !== document) return
            await state.opening
            if (client.ot_states[document.uri.toString()] === state) sendLocal(client, document, change)
        }).catch((e: Error) => {
            vscode.window.showErrorMessage(`Error while sending edit to Teamtype daemon: ${e}`)
        })
    }
}

function processSelection(event: vscode.TextEditorSelectionChangeEvent) {
    const document = event.textEditor.document
    const uri = document.uri.toString()
    const ranges = []
    for (const range of event.selections) {
        if (range.end.line >= document.lineCount || range.start.line >= document.lineCount) return
        const start = document.lineAt(range.start.line).text
        const end = document.lineAt(range.end.line).text
        if (range.start.character > start.length || range.end.character > end.length) return
        ranges.push({
            start: {line: range.start.line, character: UTF16CodeUnitOffsetToCharOffset(range.start.character, start)},
            end: {line: range.end.line, character: UTF16CodeUnitOffsetToCharOffset(range.end.character, end)},
        })
    }
    for (const client of clientsForDocument(document)) {
        client.connection.sendNotification(cursorType, {uri, ranges})
    }
}

function vsCodeChangeToTeamtypeDelta(content: string[], change: vscode.TextDocumentContentChangeEvent): Delta {
    return {
        range: vsCodeRangeToTeamtypeRange(content, change.range),
        replacement: change.text,
    }
}

function showCursorNotification() {
    vscode.window.showInformationMessage(getCursorInfo(), {modal: true})
}

export function activate(context: vscode.ExtensionContext) {
    debug("Teamtype extension activated!")

    configurations = vscode.workspace.getConfiguration("teamtype").get<{[key: string]: Configuration}>("configs", {})

    context.subscriptions.push(
        vscode.workspace.onDidChangeTextDocument(processUserEdit),
        vscode.workspace.onDidOpenTextDocument(processUserOpen),
        vscode.workspace.onDidCloseTextDocument(processUserClose),
        vscode.window.onDidChangeTextEditorSelection(processSelection),
        vscode.window.onDidChangeActiveTextEditor(drawCursors),
        vscode.commands.registerCommand("teamtype.showCursors", showCursorNotification),
    )

    openCurrentTextDocuments()

    debug("End of activation")
}

export function deactivate() {}

function debug(text: string) {
    // Disabled because we don't need it right now.
    // console.log(Date.now() - t0 + " " + text)
}

function die(text: string): never {
    vscode.window.showErrorMessage(text)
    throw new Error(text)
}

function getLines(document: vscode.TextDocument): string[] {
    let lines = new Array(document.lineCount)
    for (let line = 0; line < document.lineCount; line++) {
        lines[line] = document.lineAt(line).text
    }
    return lines
}
