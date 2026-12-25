// The CodeChat Editor, a word processor for software developers.<br>Copyright
// (C) 2024-2026 Bryan A. Jones.
//
// This file is part of the CodeChat Editor. The CodeChat Editor is free
// software: you can redistribute it and/or modify it under the terms of the GNU
// General Public License as published by the Free Software Foundation, either
// version 3 of the License, or (at your option) any later version.
//
// The CodeChat Editor is distributed in the hope that it will be useful, but
// WITHOUT ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or
// FITNESS FOR A PARTICULAR PURPOSE. See the GNU General Public License for more
// details.
//
// You should have received a copy of the GNU General Public License along with
// the CodeChat Editor. If not, see
// [http://www.gnu.org/licenses](http://www.gnu.org/licenses).
//
// `capture-extension.test.mjs` -- Exercise the VS Code capture listeners
// ====================================================================
//
// Keep the render timer and bridge sends under test control. The production
// extension registers the listeners, queues observations and serializes events.
//
// Imports
// -------
import assert from "node:assert/strict";
import { Buffer } from "node:buffer";
import { createHash } from "node:crypto";
import { EventEmitter } from "node:events";
import { readFileSync } from "node:fs";
import { createRequire } from "node:module";
import test from "node:test";
import { setImmediate } from "node:timers/promises";
import { URL } from "node:url";
import { runInNewContext } from "node:vm";

import { buildSync } from "esbuild";

// Test host
// ---------
//
// Expose the queue only in the in-memory bundle so tests can await delivery
// without polling or changing the extension's public API.
const source = readFileSync(new URL("extension.ts", import.meta.url), "utf8");
const bundle = buildSync({
    stdin: {
        contents: source + "\nexport const drain = () => captureEventQueue;",
        resolveDir: import.meta.dirname,
        loader: "ts",
    },
    platform: "node",
    format: "cjs",
    supported: { "dynamic-import": false },
    external: ["vscode", "./index.js"],
    bundle: true,
    write: false,
}).outputFiles[0].text;

const requireNode = createRequire(import.meta.url);
const noop = () => {};
const epoch = Date.parse("2026-01-01T00:00:00Z");

function editor(
    // Local name for a simulated Markdown file with both prose and code.
    fileName,
    // A mutable editor, as supplied to VS Code callbacks.
) {
    const lines = ["Prose", "~~~", "code", "~~~"];
    return {
        document: {
            fileName,
            languageId: "markdown",
            lineAt: (i) => ({ text: lines[i] }),
        },
        selection: { active: { line: 0 } },
        viewColumn: 1,
    };
}

// The token validation endpoint runs entirely inside this process.
function request(
    // Optional gate for delaying token verification.
    service,
    // The extension's status URL.
    _url,
    // Headers sent with the status request.
    options,
    // The response handler used by the token verifier.
    respond,
    // The response defaults to successful token validation.
) {
    const response = new EventEmitter();
    response.statusCode = service.statusCode ?? 200;
    respond(response);
    return {
        setTimeout: noop,
        on: noop,
        async end() {
            service.started?.resolve();
            await service.delay;
            const body = JSON.stringify({
                capture_enabled: service.enabled ?? true,
                participant_id:
                    options.headers.Authorization === "Bearer replacement"
                        ? "second"
                        : (service.participant ?? "first"),
            });
            response.emit("data", Buffer.from(body));
            response.emit("end");
        },
    };
}

// Return a fresh extension instance with recording enabled in the first editor.
async function recording() {
    const a = editor("A.md");
    const b = editor("B.md");
    const events = [];
    const notifications = [];
    const participants = [];
    const commands = {};
    const listeners = {};
    const service = {};
    const transport = { request: request.bind(null, service) };
    let token = "test-token";
    const secrets = {
        get: () => token,
        store: (_key, value) => (token = value),
        delete: () => (token = undefined),
    };
    const settings = { ClientLocation: "browser", ConsentEnabled: true };
    const notify = (key) =>
        listeners.configuration({
            affectsConfiguration: (section) =>
                `CodeChatEditor.Capture.${key}`.startsWith(section),
        });
    const config = {
        inspect: (key) => ({
            globalValue: settings[key],
            workspaceValue: settings.workspace?.[key],
        }),
        get: (key) => settings[key],
        async update(key, value) {
            settings[key] = value;
            notify(key);
            await setImmediate();
        },
    };
    const connections = [];
    const bridge = {
        sendMessageOpened: noop,
        sendMessageCurrentFile: noop,
        getMessage: () => null,
        configureCaptureService: (url, value) =>
            connections.push([events.length, url, value]),
        clearCaptureToken: () => connections.push([events.length]),
        stopServer: noop,
        getCaptureStatus: () =>
            JSON.stringify({
                state: "spooling",
                queued_events: 0,
                spooled_events: 0,
                uploaded_events: 0,
                failed_events: 0,
                quarantined_events: 0,
            }),
        async sendCaptureEvent(
            // Serialized event at the local Rust bridge, before path hashing.
            raw,
            // The local message ID, returned after any pending delay.
        ) {
            const event = JSON.parse(raw);
            if (
                bridge.failStop &&
                event.data.mode === "vscode_extension" &&
                event.event_type === "session_end"
            ) {
                throw new Error("stop not acknowledged");
            }
            events.push(event);
            if (event.event_type === bridge.delay?.type) {
                const { started, resume } = bridge.delay;
                bridge.delay = undefined;
                started.resolve();
                await resume.promise;
            }
            return events.length;
        },
    };

    const window = {
        activeTextEditor: a,
        createOutputChannel: () => ({ appendLine: noop }),
        createStatusBarItem: () => ({ show: noop }),
        showInformationMessage: (message) => notifications.push(message),
        showWarningMessage: (message) => notifications.push(message),
        showInputBox: () => "replacement",
        onDidChangeActiveTextEditor: (fn) => (listeners.focus = fn),
        onDidChangeTextEditorViewColumn: (fn) => (listeners.move = fn),
        onDidChangeTextEditorSelection: (fn) => (listeners.select = fn),
    };
    const vscode = {
        window,
        StatusBarAlignment: { Left: 1 },
        ConfigurationTarget: { Global: 1 },
        Uri: { joinPath: () => ({ fsPath: "unused" }) },
        commands: {
            registerCommand: (name, fn) => (commands[name] = fn),
        },
        workspace: {
            textDocuments: [a.document, b.document],
            getConfiguration: () => config,
            onDidChangeConfiguration: (fn) => (listeners.configuration = fn),
            onDidChangeTextDocument: (fn) => (listeners.change = fn),
            onDidSaveTextDocument: (fn) => (listeners.save = fn),
        },
        debug: {
            onDidStartDebugSession: noop,
            onDidTerminateDebugSession: noop,
        },
        tasks: { onDidStartTaskProcess: noop, onDidEndTaskProcess: noop },
    };
    const native = {
        initServer: noop,
        CodeChatEditorServer: class {
            constructor() {
                return bridge;
            }
        },
    };
    const modules = {
        vscode,
        "./index.js": native,
        http: transport,
        https: transport,
    };
    let render;
    let now = epoch;
    const entry = {};
    runInNewContext(bundle, {
        module: entry,
        require: (name) => modules[name] ?? requireNode(name),
        URL,
        Buffer,
        Date: class extends Date {
            constructor(ms = now) {
                super(ms);
            }
            static now() {
                return now;
            }
        },
        setTimeout: (fn) => (render = fn),
        clearTimeout: noop,
        setInterval: noop,
        clearInterval: noop,
    });
    const { activate, deactivate, drain } = entry.exports;
    const storage = new Map();
    activate({
        subscriptions: [],
        globalState: {
            get: (key) => storage.get(key),
            update(key, value) {
                if (key.endsWith(".ServiceParticipantId") && value) {
                    participants.push(value);
                }
                storage.set(key, value);
            },
        },
        secrets,
    });
    await commands["extension.codeChatEditorActivate"]();
    // Run the initial preview once to make A the last rendered editor. All
    // following switches occur before the next preview is allowed to render.
    await render();
    const manage = async (label) => {
        window.showQuickPick = (items) => items.find((i) => i.label === label);
        await commands["extension.codeChatCaptureStatus"]();
    };
    await manage("Turn Record Study Events On");
    const rows = (type) => events.filter((event) => event.event_type === type);
    assert.equal(rows("file_focus_changed")[0].file_path, "A.md");
    return {
        a,
        b,
        commands,
        settings,
        storage,
        bridge,
        config,
        notify,
        secrets,
        connections,
        service,
        notifications,
        participants,
        hold(
            // Block only the next send of this type.
            type,
            // The start signal and release gate for that send.
        ) {
            const started = Promise.withResolvers();
            const resume = Promise.withResolvers();
            bridge.delay = { type, started, resume };
            return { started: started.promise, release: resume.resolve };
        },
        events,
        listeners,
        rows,
        drain,
        deactivate,
        manage,
        at: (elapsed) => (now = epoch + elapsed),
        focus(
            // The new active text editor or undefined for another surface.
            next,
        ) {
            window.activeTextEditor = next;
            listeners.focus(next);
        },
    };
}

// Regressions
// -----------
test("a fast return to the rendered editor starts its next segment", async () => {
    const { a, b, focus, rows, drain, deactivate } = await recording();
    focus(b);
    focus(a);
    await drain();
    assert.deepEqual(
        rows("file_focus_changed").map((event) => event.file_path),
        ["A.md", "B.md", "A.md"],
    );
    await deactivate();
    const segments = rows("doc_session");
    assert.deepEqual(
        segments.map((event) => [event.file_path, event.data.segment_index]),
        [
            ["A.md", 0],
            ["B.md", 1],
            ["A.md", 2],
        ],
    );
    assert.equal(
        new Set(segments.map((e) => e.data.activity_episode_id)).size,
        1,
    );
    assert.deepEqual(
        rows("session_end").map(({ data }) => [data.mode, data.capture_active]),
        [
            ["doc", true],
            ["doc", true],
            ["doc", true],
            ["vscode_extension", false],
        ],
    );
});

test("focus loss pauses timing and return links the next segment", async () => {
    const { a, focus, rows, drain } = await recording();
    focus(undefined);
    focus(a);
    await drain();
    const [, loss, back] = rows("file_focus_changed");
    assert.equal(loss.file_path, undefined);
    assert.equal(loss.language_id, undefined);
    assert.equal(loss.data.focused, false);
    assert.equal(back.file_path, "A.md");
    const starts = rows("session_start").filter((e) => e.data.mode === "doc");
    assert.equal(starts.length, 2);
    assert.equal(starts[1].data.segment_index, 1);
    assert.equal(
        starts[0].data.activity_episode_id,
        starts[1].data.activity_episode_id,
    );
});

test("a transient missing editor preserves file and pane transitions", async () => {
    const { b, at, focus, rows, drain } = await recording();
    const code = editor("main.rs");
    code.document.languageId = "rust";
    at(100);
    focus(undefined);
    at(500);
    focus(b);
    at(550);
    focus(undefined);
    at(600);
    focus(code);
    await drain();
    const segments = rows("doc_session");
    assert.deepEqual(
        segments.map((e) => [
            e.file_path,
            e.data.segment_index,
            e.data.duration_ms,
        ]),
        [
            ["A.md", 0, 100],
            ["B.md", 1, 50],
        ],
    );
    assert.equal(
        segments[0].data.activity_episode_id,
        segments[1].data.activity_episode_id,
    );
    assert.deepEqual(
        rows("switch_pane").map((e) => [e.data.from, e.data.to, e.file_path]),
        [["doc", "code", "main.rs"]],
    );
});

test("only active group moves count and keep the same segment", async () => {
    const { a, b, listeners, rows, events, drain } = await recording();
    const before = events.length;
    b.viewColumn = 3;
    listeners.move({ textEditor: b, viewColumn: 3 });
    listeners.select({ textEditor: b, selections: [b.selection] });
    listeners.change({
        document: b.document,
        contentChanges: [{ range: { start: { line: 0 } } }],
    });
    await drain();
    assert.equal(events.length, before);
    a.viewColumn = 2;
    listeners.move({ textEditor: a, viewColumn: 2 });
    await drain();
    assert.equal(events.length, before + 1);
    const { data } = rows("file_focus_changed")[1];
    assert.equal(data.previous_editor_group_id, 1);
    assert.equal(data.editor_group_id, 2);
    assert.equal(data.file_changed, false);
    assert.equal(data.editor_group_changed, true);
});

test("queued focus uses the original time, column and cursor context", async () => {
    const { a, b, listeners, hold, at, focus, rows, drain } = await recording();
    const gate = hold("save");
    listeners.save(a.document);
    await gate.started;
    at(100);
    b.viewColumn = 2;
    focus(b);
    at(250);
    b.selection.active.line = 2;
    listeners.select({ textEditor: b, selections: [b.selection] });
    b.viewColumn = 3;
    b.document.languageId = "rust";
    at(2000);
    assert.equal(rows("file_focus_changed").length, 1);
    gate.release();
    await drain();
    const change = rows("file_focus_changed")[1];
    assert.equal(change.data.editor_group_id, 2);
    assert.equal(change.data.to_activity, "doc");
    assert.equal(change.language_id, "markdown");
    assert.equal(Date.parse(change.client_event_time), epoch + 100);
    assert.deepEqual(
        rows("doc_session").map((e) => [
            e.language_id,
            e.data.duration_ms,
            Date.parse(e.client_event_time),
        ]),
        [
            ["markdown", 100, epoch + 100],
            ["markdown", 150, epoch + 250],
        ],
    );
});

test("withdrawing consent discards the open segment and stops activity", async () => {
    const { b, focus, events, rows, manage, drain } = await recording();
    await manage("Turn Consent Off");
    const last = events.at(-1);
    assert.equal(last.event_type, "session_end");
    assert.equal(last.data.capture_control_only, true);
    assert.equal(last.data.capture_active, false);
    assert.equal(rows("doc_session").length, 0);
    const count = events.length;
    focus(b);
    await drain();
    assert.equal(events.length, count);
});

test("a replacement token cannot inherit queued files or an open episode", async () => {
    const { a, b, listeners, hold, focus, events, at, manage, deactivate } =
        await recording();
    const original = events.find((e) => e.data.mode === "doc");
    assert.equal(original.user_id, "first");
    const gate = hold("save");
    listeners.save(a.document);
    await gate.started;
    at(100);
    focus(b);
    at(200);
    const replacing = manage("Enter Capture Token");
    await setImmediate();
    gate.release();
    await replacing;
    at(250);
    await deactivate();
    const first = events.filter((e) => e.user_id === "first");
    assert.deepEqual(
        first
            .filter((e) => e.event_type === "doc_session")
            .map((e) => [e.file_path, e.data.duration_ms]),
        [
            ["A.md", 100],
            ["B.md", 100],
        ],
    );
    assert.deepEqual(
        first
            .filter((e) => e.event_type === "session_end")
            .map((e) => e.data.mode),
        ["doc", "doc", "vscode_extension"],
    );
    assert.equal(first.at(-1).data.closed_by, "token_replaced");
    assert.equal(first.at(-1).data.capture_active, false);
    const second = events.filter((e) => e.user_id === "second");
    assert.ok(second.every((e) => e.file_path !== "A.md"));
    assert.ok(
        second.every(
            (e) =>
                e.data.activity_episode_id !==
                original.data.activity_episode_id,
        ),
    );
    assert.deepEqual(
        second
            .filter((e) => e.event_type === "file_focus_changed")
            .map((e) => e.file_path),
        ["B.md"],
    );
    assert.deepEqual(
        second
            .filter((e) => e.event_type === "doc_session")
            .map((e) => [e.data.segment_index, e.data.duration_ms]),
        [[0, 50]],
    );
});

test("settings opt-out stops translated writes without waiting for HTTP", async () => {
    const { service, settings, listeners, events, rows, drain } =
        await recording();
    const verification = Promise.withResolvers();
    service.delay = verification.promise;
    settings.ConsentEnabled = false;
    listeners.configuration({
        affectsConfiguration: (key) =>
            "CodeChatEditor.Capture.ConsentEnabled".startsWith(key),
    });
    // Let all immediately runnable callbacks complete with HTTP still blocked.
    await setImmediate();
    const stopped = events.at(-1).data.capture_active;
    verification.resolve();
    await setImmediate();
    await drain();
    assert.equal(stopped, false);
    assert.equal(
        rows("capture_settings_changed").at(-1).data.changed_by,
        "settings_ui",
    );
    assert.equal(rows("doc_session").length, 0);
});

test("consent commands keep their source when the callback runs before update returns", async () => {
    const { manage, rows, drain, notify } = await recording();
    await manage("Turn Consent Off");
    await manage("Turn Record Study Events Off");
    await manage("Give Consent and Record Study Events");
    notify("ConsentEnabled");
    await setImmediate();
    await drain();
    const audits = rows("capture_settings_changed").slice(1);
    assert.deepEqual(
        audits.map(({ data }) => [data.changed_by, data.changed_settings]),
        [
            ["manage_capture_consent_enabled", ["ConsentEnabled"]],
            ["manage_capture_record_study_events", ["RecordStudyEvents"]],
            [
                "manage_capture_give_consent_and_record",
                ["ConsentEnabled", "RecordStudyEvents"],
            ],
        ],
    );
});

test("a failed consent command cannot label a later settings change", async () => {
    const { config, settings, notify, manage, rows } = await recording();
    config.update = () => {
        throw new Error("settings write failed");
    };
    await assert.rejects(manage("Turn Consent Off"), /settings write failed/);
    settings.ConsentEnabled = false;
    notify("ConsentEnabled");
    await setImmediate();
    assert.equal(
        rows("capture_settings_changed").at(-1).data.changed_by,
        "settings_ui",
    );
});

test("commands also audit once when the host delays its notification", async () => {
    const { config, settings, notify, manage, rows } = await recording();
    config.update = (key, value) => (settings[key] = value);
    await manage("Turn Consent Off");
    notify("ConsentEnabled");
    await setImmediate();
    assert.deepEqual(
        rows("capture_settings_changed")
            .slice(1)
            .map((e) => e.data.changed_by),
        ["manage_capture_consent_enabled"],
    );
});

test("only effective service changes close the session and drain before reconfiguration", async () => {
    const { at, rows, events, connections, settings, notify, drain } =
        await recording();
    const original = connections.at(-1)[1];
    const initial = connections.length;
    settings.workspace = { ServiceBaseUrl: "https://workspace.invalid" };
    notify("ServiceBaseUrl");
    await setImmediate();
    settings.ServiceBaseUrl = original + "/v1/capture/status/";
    notify("ServiceBaseUrl");
    await setImmediate();
    assert.equal(rows("session_end").length, 0);
    assert.equal(connections.length, initial);
    at(1200000);
    settings.ServiceBaseUrl = "https://other.example/dev";
    notify("ServiceBaseUrl");
    await setImmediate();
    await drain();
    const [offset, service] = connections.at(-1);
    assert.equal(service, settings.ServiceBaseUrl);
    const end = events[offset - 1];
    assert.equal(end.data.closed_by, "service_changed");
    assert.equal(end.data.capture_active, false);
    assert.equal(rows("doc_session")[0].data.duration_ms, 1200000);
    assert.equal(rows("file_focus_changed").length, 2);
});

test("clearing a token delivers the open segment and pending saves to the old identity", async () => {
    const { a, at, hold, listeners, manage, events, connections, rows } =
        await recording();
    const gate = hold("save");
    listeners.save(a.document);
    await gate.started;
    listeners.save(a.document);
    at(1200000);
    const clearing = manage("Clear Capture Token");
    await setImmediate();
    gate.release();
    await clearing;
    const [offset] = connections.at(-1);
    assert.deepEqual(
        events
            .slice(0, offset)
            .slice(-5)
            .map((e) => e.event_type),
        ["save", "save", "doc_session", "session_end", "session_end"],
    );
    assert.equal(rows("doc_session")[0].data.duration_ms, 1200000);
    assert.equal(events[offset - 1].data.closed_by, "token_cleared");
    assert.equal(events[offset - 1].data.capture_active, false);
    assert.ok(events.slice(0, offset).every((e) => e.user_id === "first"));
});

test("validation drains the old session after an external credential change", async () => {
    const { secrets, storage, at, manage, events, connections } =
        await recording();
    at(300);
    secrets.store("token", "replacement");
    // A second window may have already validated the replacement.
    storage.set(
        "CodeChatEditor.Capture.TokenHash",
        createHash("sha256").update("replacement").digest("hex"),
    );
    storage.set("CodeChatEditor.Capture.ServiceParticipantId", "second");
    await manage("Validate Capture Token");
    const [offset] = connections.at(-1);
    const closing = events.slice(0, offset).slice(-3);
    assert.deepEqual(
        closing.map((e) => [e.event_type, e.user_id, e.data.closed_by]),
        [
            ["doc_session", "first", "credentials_changed"],
            ["session_end", "first", "credentials_changed"],
            ["session_end", "first", "credentials_changed"],
        ],
    );
    assert.equal(events.at(-1).user_id, "second");
});

test("a failed native stop blocks credential changes until a confirmed stop", async () => {
    const { secrets, bridge, manage, connections, events } = await recording();
    const before = connections.length;
    bridge.failStop = true;
    await assert.rejects(manage("Enter Capture Token"), /could not confirm/);
    assert.equal(secrets.get(), "test-token");
    assert.equal(connections.length, before);
    bridge.failStop = false;
    await manage("Enter Capture Token");
    assert.equal(events.at(-1).user_id, "second");
});

test("a participant change requires a confirmed stop and fresh permission", async () => {
    const {
        service,
        bridge,
        manage,
        storage,
        participants,
        notifications,
        events,
        b,
        focus,
        drain,
        hold,
        connections,
    } = await recording();
    const previous = events.length;
    service.participant = "second";
    bridge.failStop = true;
    await manage("Validate Capture Token");
    focus(b);
    await drain();
    assert.equal(participants.at(-1), "first");
    assert.equal(storage.get("CodeChatEditor.Capture.CaptureEnabled"), false);
    assert.equal(events.length, previous);
    assert.ok(!notifications.includes("CodeChat capture token accepted."));
    await manage("Show Current Capture State");
    assert.match(notifications.at(-1), /waits for a valid portal token/i);

    // A successful retry of the stop cannot restore the first participant's
    // offline recording permission after the portal reassigned the token.
    const before = connections.length;
    const stop = hold("session_end");
    bridge.failStop = false;
    service.statusCode = 503;
    const retry = manage("Validate Capture Token");
    await stop.started;
    assert.equal(events.at(-1).user_id, "first");
    assert.equal(events.at(-1).data.capture_control_only, true);
    assert.equal(connections.length, before);
    stop.release();
    await retry;
    assert.equal(events.length, previous + 1);
    assert.equal(participants.at(-1), "first");

    service.statusCode = 200;
    await manage("Validate Capture Token");
    assert.equal(participants.at(-1), "second");
    assert.equal(events[previous + 1].event_type, "session_start");
    assert.equal(events[previous + 1].user_id, "second");
    assert.equal(events.at(-1).file_path, "B.md");
});

test("a failed pause while validating cannot bypass the participant stop", async () => {
    const { service, bridge, manage, participants, rows } = await recording();
    service.participant = "second";
    const pending = Promise.withResolvers();
    service.started = Promise.withResolvers();
    service.delay = pending.promise;
    const validating = manage("Validate Capture Token");
    await service.started.promise;
    bridge.failStop = true;
    await manage("Turn Record Study Events Off");
    pending.resolve();
    await validating;
    await manage("Turn Record Study Events On");
    assert.equal(participants.at(-1), "first");
    assert.equal(rows("file_focus_changed").length, 1);
    assert.equal(
        rows("capture_settings_changed").at(-1).data.capture_active,
        false,
    );
});

test("a pause during replacement validation cannot use the old participant", async () => {
    const { service, manage, events, connections } = await recording();
    const pending = Promise.withResolvers();
    service.started = Promise.withResolvers();
    service.delay = pending.promise;
    const replacing = manage("Enter Capture Token");
    await service.started.promise;
    const [offset] = connections.at(-1);
    await manage("Turn Record Study Events Off");
    pending.resolve();
    await replacing;
    assert.ok(!events.slice(offset).some((e) => e.user_id === "first"));
    assert.equal(events.at(-1).data.capture_active, false);
});

test("a pause during token replacement cancels stale activity even after resume", async () => {
    const { a, b, listeners, hold, focus, manage, events, connections } =
        await recording();
    const gate = hold("save");
    listeners.save(a.document);
    await gate.started;
    focus(b);
    const replacing = manage("Enter Capture Token");
    await setImmediate();
    const before = connections.length;
    const stop = hold("session_end");
    const pause = manage("Turn Record Study Events Off");
    await setImmediate();
    const resume = manage("Turn Record Study Events On");
    await setImmediate();
    gate.release();
    await stop.started;
    await setImmediate();
    assert.equal(connections.length, before);
    stop.release();
    await Promise.all([replacing, pause, resume]);
    const first = events.filter((e) => e.user_id === "first");
    assert.ok(!first.some((e) => e.event_type === "doc_session"));
    assert.ok(
        !first.some(
            (e) =>
                e.file_path === "B.md" && e.event_type === "file_focus_changed",
        ),
    );
    assert.equal(events.at(-1).user_id, "second");
});

for (const [method, action] of [
    ["store", "Enter Capture Token"],
    ["delete", "Clear Capture Token"],
]) {
    test(`a failed token ${method} resumes the existing identity`, async () => {
        const {
            secrets,
            manage,
            focus,
            b,
            rows,
            listeners,
            drain,
            notifications,
        } = await recording();
        secrets[method] = async () => {
            throw new Error("keyring error");
        };
        await assert.rejects(manage(action), /keyring error/);
        focus(b);
        listeners.save(b.document);
        await drain();
        assert.deepEqual(
            rows("file_focus_changed").map((e) => [e.user_id, e.file_path]),
            [
                ["first", "A.md"],
                ["first", "A.md"],
                ["first", "B.md"],
            ],
        );
        assert.equal(rows("save").at(-1).user_id, "first");
        assert.ok(!notifications.includes("CodeChat capture token cleared."));
    });
}

test("a keyring that deletes before rejecting cannot restart the cleared token", async () => {
    const { secrets, manage, b, focus, rows, drain } = await recording();
    const remove = secrets.delete;
    secrets.delete = async () => {
        remove();
        throw new Error("keyring error");
    };
    await assert.rejects(manage("Clear Capture Token"), /keyring error/);
    focus(b);
    await drain();
    assert.equal(rows("file_focus_changed").length, 1);
    assert.equal(rows("session_end").at(-1).data.capture_active, false);
});

test("resume during a pending pause starts a fresh recording", async () => {
    const { b, hold, manage, focus, rows, drain } = await recording();
    const gate = hold("session_end");
    const pausing = manage("Turn Record Study Events Off");
    await gate.started;
    const resuming = manage("Turn Record Study Events On");
    await setImmediate();
    gate.release();
    await Promise.all([pausing, resuming]);
    focus(b);
    await drain();
    assert.deepEqual(
        rows("file_focus_changed").map((e) => e.file_path),
        ["A.md", "A.md", "B.md"],
    );
    assert.equal(rows("doc_session")[0].data.segment_index, 0);
});

test("a study task cannot overtake its queued focus event", async () => {
    const { a, b, hold, listeners, commands, focus, rows, drain } =
        await recording();
    const gate = hold("save");
    listeners.save(a.document);
    await gate.started;
    focus(b);
    const task = commands["extension.codeChatCaptureTaskStart"]();
    gate.release();
    await task;
    await drain();
    const [start] = rows("task_start");
    assert.equal(start.file_path, "B.md");
    assert.ok(
        start.sequence_number > rows("file_focus_changed")[1].sequence_number,
    );
});

test("a replacement supersedes validation while the prior participant stops", async () => {
    const { service, hold, manage, events, participants, notifications } =
        await recording();
    service.participant = "stale";
    const gate = hold("session_end");
    const validating = manage("Validate Capture Token");
    await gate.started;
    const replacing = manage("Enter Capture Token");
    await setImmediate();
    gate.release();
    await Promise.all([validating, replacing]);

    assert.equal(participants.at(-1), "second");
    assert.ok(!participants.includes("stale"));
    assert.ok(!events.some((e) => e.user_id === "stale"));
    assert.equal(events.at(-1).user_id, "second");
    assert.equal(
        notifications.filter((m) => m === "CodeChat capture token accepted.")
            .length,
        1,
    );
});

test("a queued pause cannot deactivate recording after resume", async () => {
    const { a, hold, listeners, manage, events } = await recording();
    const gate = hold("save");
    listeners.save(a.document);
    await gate.started;
    const pausing = manage("Turn Record Study Events Off");
    await setImmediate();
    const pause = events.at(-1);
    assert.equal(pause.event_type, "capture_settings_changed");
    assert.equal(pause.data.capture_active, false);
    const resuming = manage("Turn Record Study Events On");
    await setImmediate();
    gate.release();
    await Promise.all([pausing, resuming]);

    const afterPause = events.slice(events.indexOf(pause) + 1);
    const resume = afterPause.findIndex(
        (e) =>
            e.event_type === "capture_settings_changed" &&
            e.data.capture_active,
    );
    assert.ok(resume >= 0);
    assert.ok(afterPause.slice(resume).every((e) => e.data.capture_active));
});

test("same-token validation preserves focus and timing until disabled", async () => {
    const { a, b, at, focus, service, manage, rows, events, drain } =
        await recording();
    const pending = Promise.withResolvers();
    service.started = Promise.withResolvers();
    service.delay = pending.promise;
    const validating = manage("Validate Capture Token");
    await service.started.promise;
    at(100);
    focus(b);
    at(250);
    focus(a);
    await drain();
    pending.resolve();
    await validating;
    assert.deepEqual(
        rows("file_focus_changed").map((e) => e.file_path),
        ["A.md", "B.md", "A.md"],
    );
    assert.deepEqual(
        rows("doc_session").map((e) => [e.file_path, e.data.duration_ms]),
        [
            ["A.md", 100],
            ["B.md", 150],
        ],
    );

    service.enabled = false;
    await manage("Validate Capture Token");
    assert.equal(events.at(-1).data.capture_active, false);
    const count = events.length;
    focus(b);
    await drain();
    assert.equal(events.length, count);
});
