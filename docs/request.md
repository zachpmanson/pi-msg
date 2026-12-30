# Stateless XMPP requests

An app sends its own prompt, data and JSON Schema in one direct message. The receiver keeps one XMPP connection open but starts a fresh, tool-free Pi invocation for **each** job. It validates the answer and sends `result.json` back to the sending resource in the same thread. It never applies a change for the caller. Multiple apps can share one receiver without sharing model context.

## Configure

Use a dedicated JID. `mode` and `allowedSenders` are settings on the existing account, not new credential types. Example `config.json` (keep private):

```json
{
  "accounts": {
    "ai": {
      "jid": "ai@chat.example.com",
      "password": "REPLACE_ME",
      "owner": "owner@chat.example.com",
      "mode": "request",
      "allowedSenders": ["pen@chat.example.com", "stash@chat.example.com"],
      "timeoutSeconds": 120,
      "maxQueued": 10
    }
  }
}
```

Set `model` to the desired Pi model. `pi-msg --check` validates the configuration without connecting. Run `PI_MSG_ACCOUNT=ai pi-msg` with a Pi CLI supporting the isolation flags in [request_pi.go](../internal/pimsg/request_pi.go) (available in the flake’s Pi 1.5.2 and in 1.10.0). Use a dedicated service user, a writable private config directory, and provider credentials in its Pi `auth.json`. The worker uses a temporary agent directory with only an auth symlink; it doesn't load the normal account's models, extensions, prompt files or settings. Keep credentials and application prompts on the backend.

- Missing `mode` means `chat`. Ordinary chat DMs remain owner-only: request options cannot open a privileged chat session. Request mode ignores incoming presence and subscription requests. It does not join rooms, replay MAM, load chat sidecars, process slash commands (even from the owner), run reconciliation or expose the chat tool relay.
- `allowedSenders` omitted means owner-only. A nonempty list **replaces** that default with the exact permitted bare user JIDs. Resources of the same account share a limit and retry namespace. Empty, null, repeated or resource-qualified entries are invalid. `allowArbitraryJid` is unrelated and cannot be combined with request mode.
- **`"allowedSenders": "*"` is public**, including federation. Anyone who can reach the receiver can spend provider quota. Only enable this deliberately with a separate provider budget. Open mode allows 3 new calls per sender per rolling minute and 100 per receiver per rolling 24 hours; private mode allows 10 and 1,000 respectively. Open mode also limits admission (including retries and malformed bodies) to six messages per sender and 256 distinct senders per one-minute window, dropping excess traffic after a single rate-limit notice where possible. These are call limits, not dollar or token limits. Failed or interrupted model runs count too.
- One model run/upload at a time. `maxQueued` (1–100, default 10) bounds waiting jobs. `timeoutSeconds` (1–600, default 120) limits each model run, not queue time. Uploads have a separate 120-second timeout. There is no durable input queue.

## Wire format

Send `type="chat"` with a unique, opaque `<thread>` (1–128 UTF-8 bytes, e.g. a UUID) and one `<body>` containing a JSON object. Escape XML normally. Only direct core body and thread elements count. Messages without a usable thread, from unapproved senders, or wrapped as archive results, file links or group messages are ignored. No prompt concatenation or multi-message context.

```json
{
  "prompt": "Trim surrounding spaces from the supplied labels, preserving order.",
  "input": ["  First ", "Second  "],
  "responseSchema": {
    "type": "object",
    "properties": {"labels": {"type": "array", "items": {"type": "string"}}},
    "required": ["labels"],
    "additionalProperties": false
  }
}
```

The body must contain exactly these three fields. `prompt` is a nonblank string; `input` is any JSON value. Limit: 64 KiB request, 128 KiB response, 32 levels, no duplicate keys. The JSON Schema 2020-12 subset is bounded to 8 KiB after JSON encoding and eight nested schema levels. Each schema needs `type`. Supported keywords: `properties` (up to 64), `required`, boolean `additionalProperties`, `items`, `minItems`, `maxItems`, `minLength`, `maxLength`, `minimum`, `maximum`, `enum` (up to 64), `const`, `title`, `description`. Length and item bounds must be integers from 0 to 131072. References, external loads, regexes, combinators and unknown keywords are rejected before inference.

**Success:** one threaded XEP-0066 out-of-band message pointing to the XEP-0363 upload. The bridge chooses the file name, content, thread and destination, not the model. The file contains just the validated JSON value, e.g. `{"labels":["First","Second"]}`. No second chat confirmation is necessary.

**Failure:** a threaded `type="normal"` message such as `{"error":"invalid_result"}`. Codes: `invalid_request`, `too_large`, `invalid_schema`, `busy`, `rate_limited`, `conflict`, `already_started`, `storage_failed`, `model_failed`, `timeout`, `invalid_result`, `upload_failed`, `delivery_failed`. Error delivery is best effort under overload or disconnection; set a client deadline. Untrusted content never appears in an error.

**Retries:** reuse the same thread ID and identical body for a transport retry. While pending, identical requests coalesce. A completed duplicate reuses the link or cached failure, not another model run. Different content with the same key is a conflict. A new intentional attempt needs a new thread ID and the complete request. Receipts are scoped to the authenticated sender's bare JID and thread, not stanza IDs. Run only one receiver per JID, with a stable config directory. A lock and private `requests-<digest>.json` beside the config protect hashed receipts across process restarts. After a restart, an existing reservation returns `already_started` rather than repeating an uncertain call. Receipts expire after 24 hours, pruned on subsequent work. Do not replay old jobs after that window.

## Privacy and application responsibilities

Stateless inference is not end-to-end encryption or zero retention. The input goes to the model provider. XMPP archives may contain the prompt and result URL. Anyone with the upload link may be able to read the file until the upload service deletes it. **Use non-sensitive data only** unless the deployment separately protects message and attachment contents. Temporary working files are removed after use; links are cached in process memory, not in the receipt file.

Verify the reply's sender and thread. Restrict downloads to the expected HTTPS upload origin and path, refuse redirects, limit response bytes, and never forward credentials. Revalidate the result and enforce application rules before previewing. On apply, recheck the user and source revision; never silently apply stale edits.

## Disposable test

`go test ./internal/pimsg -run '^TestRequest'` runs offline. For an opt-in real XMPP/file round trip, point `PI_MSG_LIVE_REQUEST_CONFIG` at a separate private fixture with three disposable, roomless accounts named `receiver`, `one`, `two`; use request mode on `receiver` and allow the other two bare JIDs. Set `PI_MSG_LIVE_UPLOAD_ORIGIN` to the expected HTTPS origin. Run `go test ./internal/pimsg -run '^TestLiveRequest$' -count=1 -timeout=60s`. This uses a deterministic fake `pi`, checks two callers sharing a thread ID and a third request on a fresh thread, verifies downloaded files, retries one request and checks a threaded error. No live provider is needed.
