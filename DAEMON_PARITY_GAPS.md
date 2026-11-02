# Daemon parity gaps: mock dashboard to gRPC service

**Scope:** this document covers the daemon's gRPC contract and service/storage/device behavior needed by the current placeholder dashboard UI. The Go browser-facing bridge and frontend integration work is tracked in the [dashboard parity gap inventory](https://github.com/benbaptist/meshwarden-dashboard/blob/main/FRONTEND_PARITY_GAPS.md).

## Summary

The daemon already has a substantial operational gRPC surface: status and device queries/configuration, contact sync/list/remove, ping, direct and channel messaging, channel listing/history backfill, packet queries/statistics, event streaming, raw commands, and proxy status. The main work to reach the mock UI is not creating a daemon from scratch; it is filling specific contract and persistence gaps, and exposing them through the dashboard Go bridge after the RPCs exist.

The Go bridge currently maps every unary daemon RPC to REST and relays `StreamEvents` via WebSocket. Adding a daemon RPC therefore also requires a route and updated generated Go stubs in the dashboard repository. See the corresponding [dashboard gap inventory](../dashboard/FRONTEND_PARITY_GAPS.md).

## Current relevant daemon capabilities

- `GetStatus` reports connection state, device identity, daemon version, transport, and storage counts.
- Generic device RPCs expose device/self/battery/stats payloads; setters, advertise, and reboot issue device commands.
- Contact storage/listing supports device sync, contact metadata, on-device status, pagination/filtering, last-seen tracking, and removal-from-device (retaining archived records).
- Message storage records direct/channel inbound and outbound messages, ack state, origin, SNR, path length, channel slot/stable identity, and supports history queries. Daemon events stream live events.
- Channel tracking reads configured channel slots from the connected node, stores channel secrets and stable IDs internally, and backfills channel attribution for stored messages.
- Ping supports repeater and room-server contacts and returns elapsed time/SNR trace data.

## Gaps to close for the current mock UI

| Mock UI behavior/data | Status in daemon | Daemon work required |
|---|---|---|
| Manual Add contact by public key, type, optional local name | **Missing** | Define an RPC to add/import a contact and establish what it means on-device versus daemon-only. Implement validation, database/service semantics, and (if the device must be updated) the appropriate command. Current `SyncContacts` only fetches the device contact list; `RemoveContact` asks the device to remove a contact and marks its DB row off-device. |
| Per-contact battery/SNR telemetry and fetch history | **Missing** | Define a typed request/response for target key and password, fetch operation, error/timeout semantics, and returned metrics. Decide whether history belongs in daemon storage or is a browser-only history. Implement service and storage as required. Current `GetBattery` is for the connected companion, not remote contacts; there is no telemetry RPC or telemetry table. |
| Room-server password authentication/session state | **Missing** | Define a real room-auth RPC/command and response that can distinguish authentication success/failure as the device/protocol permits. Define whether auth state is per browser session, daemon process, or persisted. No current room-auth or user-session contract exists. |
| Repeater remote administration (advertisements, ACLs, radio settings) | **Missing / feature scope unspecified** | Specify supported operations, target identity, authorization, command serialization, and results. Implement typed RPCs and device/proxy command paths for the explicitly selected operations. Existing `SetName`, `SetRadio`, `SetTxPower`, `SetCoords`, `SetTime`, `SendAdvert`, and `Reboot` configure/operate the connected local device; they do not constitute remote repeater administration. |
| Create private channel with generated secret and join on device | **Missing** | Add a typed operation to configure a channel slot with name and 16-byte secret, plus success/error result and slot/stable ID. Ensure `ChannelTracker` observes/resyncs the set-channel operation and the store records the association. Existing `ChannelStore` can retain secrets/IDs and tracker can read slots, but no gRPC method currently writes a channel. |
| Join private channel by supplied secret and local label | **Missing** | Same typed channel-slot configuration operation, including validation and duplicate/full-slot behavior. Do not expose channel secrets in ordinary list responses unless needed and intentionally authorized. |
| Join/re-join a public hashtag channel | **Missing / semantics need definition** | Define whether this means allocating a named channel slot with a known/default secret or some other device configuration. Implement the typed operation and persist/sync the resulting slot. Current list/send/backfill APIs do not configure channels. |
| Channel configuration metadata/secrets in list response | **Partial** | `ListChannels` returns only current slot/index, name, and stable ID (while `ChannelStore` internally holds the secret). Add only the metadata the UI truly needs; if returning secrets is required, define access control and minimize exposure. Flags/frequency/bandwidth/SF/CR are also present in the proto shape but the service currently does not populate them. |
| Contact path mode/hops and path editing | **Partial** | Contact records carry raw `out_path` and `out_path_len`, but not the mock's normalized `{mode,hops}` model; there is no typed RPC to edit the path. Define canonical path semantics and an update RPC (mode plus validated hop hashes, appropriate hash width), update the device and stored record consistently, and return the canonical state. The dashboard should not infer a writable path model from raw fields without this contract. |
| Path hash width | **Missing from API** | The mock uses a user-selectable 1/2/4-byte hash width. Decide whether this is a network/device-reported property or a UI preference. If daemon-owned, include it in a typed status/config response; otherwise keep it client-side. |
| Contact hardware/firmware and remote battery/SNR fields | **Partial / missing** | `Contact` exposes name/type/flags/path/coordinates/timestamps/on-device; no typed hardware, firmware, battery, or SNR fields exist. Decide which values the underlying library/device actually reports and add fields only when there is a reliable source. Generic self/device JSON may have local-device details but does not solve remote-contact detail fields. |
| Room conversation sender labels | **Partial** | Current `MessageRecord` includes peer, scope, direction, text, and transport metadata, but no sender/display name. Determine whether the incoming event payload supplies a sender identity for room messages; if it does, capture and persist it and expose it in the proto. If not, do not promise names the daemon cannot determine. |
| Channel unread/read markers | **Not daemon-backed today** | Current database stores messages but no per-user channel read cursor/unread counts. For the current single-user browser UI, keep read/unread state client-side. If it must survive browsers/devices, add per-user/session read-cursor storage and an RPC rather than deriving unread from a synthetic mock count. |
| User account identity, role, logout/session | **Missing in daemon; likely outside daemon responsibility** | Current daemon status reports the connected node identity, not dashboard users or roles. Dashboard bearer-token auth is implemented in Go. Decide whether the mock's `Owner` role/logout imply a real multi-user/session product; if yes, define that auth/session layer at the dashboard/backend boundary. Do not add daemon user-account concepts unless the daemon is meant to own them. |

## Notes on existing implementation to reuse

- `ContactStore` already archives records when removed from the device (`on_device=false`) and preserves historical messages; an Add-contact operation should respect this model.
- `ChannelStore` already persists channel secrets and stable IDs; `ChannelTracker` reads device slots and updates records. The missing piece for UI channel creation/join is a write operation and a well-defined public-channel configuration flow.
- `MessageStore` already supports stable channel IDs and history filtering; the frontend can identify channel histories by `channel_id` instead of the mock's invented string IDs once Go/frontend adapters are updated.
- `EventRecorder` records contacts, messages, acks, adverts, raw packet data, and contact deletion; `StreamEvents` supplies a live event firehose. These are the basis for live UI updates, but browser reconnect/refetch and event-to-view mapping are separate dashboard work.
- Raw commands are a low-level escape hatch, not a substitute for stable typed APIs for the user-facing operations above. Typed RPCs give validation, explicit errors, contract tests, and safe JSON semantics.

## Suggested implementation order

1. Lock down canonical contact, message, channel, and path fields (including which values are truly available and how absent values are represented).
2. Wire the dashboard to existing gRPC-backed endpoints before extending the daemon; use that integration to expose contract mismatches.
3. Prioritize missing operations actually presented as user actions: contact import/add, channel configuration/join, and path editing. For each, define validation and device/DB consistency before adding RPCs.
4. Decide whether telemetry, room auth, repeater admin, and dashboard user/session concepts are in the committed UI parity scope; their UI concepts need explicit semantics before implementation.
5. Add focused daemon service/storage tests, regenerate daemon and dashboard protobuf artifacts from the shared proto, add Go REST routes/tests, and add browser adapter/interaction tests. Verify both connected and device-unavailable/error cases.

This is a gap inventory, not an implementation: no daemon code, proto definitions, or API behavior are changed by this document.
