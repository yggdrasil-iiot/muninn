# Q-wire event v1: joining results and intake coverage

## Status

- Version: 1
- Accepted: 2026-12-25. No code implements it yet.
- Written: 2026-12-25. Reviewed three times by two advisors on the same day. After the first review, the coverage rules were replaced. After the second review, they were corrected. After the third review, the server conditions were completed.
- Owner: `muninn` (the producer).
- Consumers: `vor`, the `forseti` bridge and engine, the `sparkplug-governance-lab` JSON bridge, `muninn-confirm`.
- Base: `q-wire.md` (v1, W1 to W8) and `q-wire-v2.md` (W9 to W24). Neither file is changed. The table "Which Q-wire rules apply" says which of their rules hold here.
- Design: `../design/2026-12-25-joining-result-events.md`.
- Change rule: a change to a field or a rule of this file is a new version.

## Why

A tightening tool reports each result once, as an OPC UA event. Q-wire v2 numbers read cycles, so it cannot carry a record that exists because something happened.

`sample_seq` shows what was lost after Muninn numbered it. It does not show a result that never reached Muninn. A consumer needs to tell "no tightening happened" from "a result may have been missed".

## Scope

- One message carries one joining result, or one entry about the intake itself.
- The records come from their own edge node and their own device. That edge node sends no samples.
- Muninn only subscribes and reads. It calls no method, writes nothing, and never asks for a result again.
- Not in this contract: torque and angle curves, step results, batch and job results, how a consumer assigns a result to a vehicle, how many results a vehicle needs, and storage confirmation (`store-confirmation.md`, which applies unchanged).

## Fields on every metric

| Field | Where | Type | Presence | Meaning |
| --- | --- | --- | --- | --- |
| `record_kind` | metric property | `String` | every metric of a `DDATA` and of the `DBIRTH` | `joining-result`, `intake-coverage`, or, in the `DBIRTH` only, `declaration`. |
| `sample_stream`, `sample_seq` | as in v2 | as in v2 | every metric of a `DDATA` | The stream and number of the record. |
| `is_historical`, `definition_sha256` | as in v2 | as in v2 | as in v2 | The message is a replay, and the definition it was read under. A record stored while the session was down is sent as a replay, also the first time. |

`sampled_at` is not used. The `NBIRTH` is the same as in Q-wire and carries no `record_kind`.

## Intake metrics

An `intake-coverage` record carries exactly the metrics listed for its entry. Only the metrics marked "may be missing" may be `is_null`, with `missing_reason` `not-provided`. Times are epoch milliseconds, rounded down, in `Int64`. They are values; an intake metric has no metric timestamp. An `idle` record carries `Intake/Entry` only.

| Metric | Type | Entry | Meaning |
| --- | --- | --- | --- |
| `Intake/Entry` | `String` | all | `opened`, `through`, `idle`, `lost`, or `rejected`. |
| `Intake/ConfigSha256` | `String` | `opened` | SHA-256 of the intake configuration file, 64 lowercase hex characters. |
| `Intake/ServerTime` | `Int64` | `through` | The server's clock, as received on the subscription (E13). |
| `Intake/EventDelayMs` | `Int64` | `through` | Maximum time from an event's `Time` until the server puts the event into the subscription queue, from the intake configuration. It is 0 or more and stays the same across the whole stream. |
| `Intake/Reason` | `String` | `lost`, `rejected` | See the reason tables. |
| `Intake/EventTime` | `Int64` | `rejected` | The event `Time`. May be missing. |
| `Intake/ResultId` | `String` | `rejected` | `ResultId` as received. May be missing. |
| `Intake/SequenceNumber` | `String` | `rejected` | `SequenceNumber` as in E9. May be missing. |

Names that start with `Intake/` are reserved. A governed definition must not contain one. These metrics are not in the governed definition, and egress validation accepts exactly the names and types of this table.

## Rules

### Messages

- **E1.** One device sends all records of one intake configuration. Every `DDATA` of that device follows this contract. A new configuration starts a new process and so a new stream.
- **E2.** The `DBIRTH` declares every member of the governed definition and every metric of the intake table. Each is `is_null` with `missing_reason` `no-record` and `record_kind` `declaration`. It carries no sample number and never carries an earlier result.
- **E3.** A `joining-result` record carries every member of the governed definition and no `Intake/` metric. An `intake-coverage` record carries `Intake/` metrics only. A record is checked as a whole before it is stored; no single metric is dropped from it.
- **E4.** Muninn stores each record before sending it. While Muninn cannot store a record, it stores and sends nothing after it. Results and intake entries share one stream and one numbering, in the order Muninn receives what they report. For notifications of one subscription, that is the order in E12. Record 0 of a stream is `opened`.
- **E5.** `record_kind` is part of the content of a record (W11).

### Joining results

- **E6.** Each result Muninn receives becomes one record, even when Muninn receives the same `ResultId` again. Muninn does not remove duplicates because a controller may reuse an ID. Each received result event becomes one `joining-result` or one `rejected`, never both.
- **E7.** The metric timestamp of every member is the event `Time`, also on a member without a value. `ua_statuscode`, `Quality`, and `ua_server_timestamp` are absent, because the event carries none for these fields.
- **E8.** A member the server did not send is `is_null` with a `missing_reason`. Muninn fills in no default, no vehicle from a time or a visit, and no position from the order of arrival. It converts no unit. The intake configuration names the source item, the unit, and the type of every member.
- **E9.** `SequenceNumber` is sent as a `String` of decimal digits, 0 to 18446744073709551615, without leading zeros. Its source is `UInt64`, and a consumer that reads numbers as binary64 cannot hold every value.
- **E10.** The governed definition contains at least `ResultId` (`String`) and `IsPartial` (`Boolean`). When `IsPartial` is missing on the wire, the consumer reads the result as final.

New missing reasons:

| Value | When |
| --- | --- |
| `not-provided` | The server did not send the item. |
| `ambiguous` | More than one item matches the configured selection. |
| `unit-mismatch` | The unit is absent or is not the configured one. `NamespaceUri` and `UnitId` are both compared. |
| `no-record` | A `DBIRTH` declares the metric. |

`type-mismatch` from v1 also applies. A consumer treats an unknown reason as missing and keeps the raw string.

### Intake entries

- **E11.** The events and the value of `ServerStatus.CurrentTime` are monitored items of one subscription. The time item is created after the event item, with a queue size of 1. The subscription asks for no limit on notifications per publish (`MaxNotificationsPerPublish` 0). Muninn does not start the intake when an item was not created or when the server's revised queue size of the time item is not 1.
- **E12.** Muninn writes `opened` when both items of a new subscription exist. No record reporting anything received on that subscription has a lower number. Muninn processes a subscription's notifications in the order of their OPC UA sequence numbers, even when they arrive out of order. When a notification is missing, nothing after it receives a number until `Republish` fetches it or Muninn writes `lost` in its place. Inside one notification message, any order is allowed.
- **E13.** `through` carries a value of the time item of the subscription of the latest `opened`, and only a value whose status is Good. It is written once, at the place where that value was received among the events. A value of any other subscription, a value read in another way, and Muninn's own clock are never used. Not every received value needs a record.
- **E14.** When no record was written for a fixed interval, Muninn writes an `idle`. It says nothing about the intake. It gives a stored last record a chance to be confirmed or sent again (`store-confirmation.md`, C14), as long as the confirmer runs. The interval is an operating setting.
- **E15.** `lost` is written for every loss signal, at the place in the order where the signal was received. When Muninn's own queue had to drop something, `lost` stands where the dropped items would have stood. A new subscription is never dropped from that queue. A loss signal of a subscription that was already replaced needs no `lost`.
- **E16.** Results of a replaced subscription that arrive late are sent like any other result.
- **E17.** When no usable value of the time item (E13) arrives within the expected time, Muninn reads the server time to test the connection. If the read fails, Muninn waits for the connection. If reads succeed and the subscription still delivers no usable value, Muninn writes `lost` with `subscription-silent` and subscribes again.
- **E18.** Muninn writes `lost` with `time-order` in two cases. First, a value of the time item is lower than the previous one. Muninn writes the `lost` before the record of that value. Second, a result event of the current subscription does not fit the settings. Its `Time` is later than the second value of the time item received after it, or earlier than the second-to-last value received before it, minus `Intake/EventDelayMs`. This check covers every result event with a `Time`, including one that becomes a `rejected`. The result keeps its own record. Muninn writes the `lost` as soon as the check fails, before any later record. Only values with status Good received on that subscription count, including those without a record. A result whose `IsGeneratedOffline` is true is not checked for being too early. Muninn reads that field for this check even when the governed definition does not contain it. After a result causes a `time-order`, Muninn writes no more `through` in that stream because the setting or the clock is known to be wrong. The operator corrects the configuration and starts it again.

Loss reasons:

| Value | When |
| --- | --- |
| `subscription-lost` | The server ended the subscription, or it could not be transferred. |
| `subscription-silent` | The connection works, but the subscription is silent. |
| `queue-overflow` | The server reported an event queue overflow. |
| `notification-lost` | A notification is missing and cannot be fetched again. |
| `store-failed` | Muninn's own queue dropped items because the store could not be written in time. |
| `time-order` | See E18. |

Rejection reasons. The first reason in this order that fits is used.

| Value | When |
| --- | --- |
| `undecodable` | The event or the result could not be decoded. |
| `requested-result` | The event is a `RequestedResultEventType`. The server-side filter already excludes it; this is a second check. |
| `time-missing` | The event has no `Time`. |
| `result-id-missing` | `ResultId` is absent, empty, or `NA`. |
| `classification-missing` | `Classification` is absent and the intake configuration does not allow it. |
| `unsupported-classification` | `Classification` is not 1 (`SINGLE_RESULT`). |

A consumer treats an unknown reason of either table like the known ones and keeps the raw string.

### What a consumer may conclude

These rules work on the set of records a consumer holds, ordered by number. The order of arrival does not matter.

- **E19.** No record of this contract is a current value. A consumer does not cache one, and does not publish one as current. This includes the `DBIRTH`.
- **E20.** A run is a series of held records of one stream with consecutive numbers. These end a run and belong to none: a missing number, a malformed or conflicting record (W23), an unknown `record_kind` or `Intake/Entry`, an `opened`, a `lost`, and a `rejected` without `Intake/EventTime`. A `through` whose `Intake/ServerTime` is lower than the one before it starts a new run. A run never crosses two streams. An `idle` belongs to a run and changes nothing in it.
- **E21.** Take the different `Intake/ServerTime` values of the `through` records of a run in order: S1, S2, to Sk. The run confirms the stretch from S2 to S(k-1) less `Intake/EventDelayMs`. Both ends are exclusive. With fewer than four values, or when the end is not later than the start, it confirms nothing.
- **E22.** The first and last values are omitted for a reason. A time value and the events in the same message can be processed in either order. S2 is sampled after the message with S1 is complete, so nothing lost before the run has a `Time` later than S2. Every event with a `Time` before S(k-1) minus the delay is in the queue when S(k-1) is sampled, or is already sent. That event, or the signal of its loss, arrives in a message before the one with Sk. Both statements require the server conditions under "Limits and open points".
- **E23.** Two runs are never joined. Nothing outside a confirmed stretch is confirmed, and silence confirms nothing. An event `Time` does not extend a stretch.
- **E24.** A record that arrives later can add to a confirmed stretch. Only a conflict (W23) takes one back; the conclusion is then made again without that record.
- **E25.** A visit is covered only when it lies in one confirmed stretch after it is widened on both sides by the largest difference between the server's clock and the clock that timed the visit. When that difference is not known, the visit is not covered.
- **E26.** A confirmed stretch means that every result with a `Time` in that stretch that the server puts into the subscription queue is held as a `joining-result` or a `rejected`. This includes any result the server later drops from the queue. It does not mean that every tightening is reported. A result that never enters the queue cannot be seen here. This statement does not include results whose `IsGeneratedOffline` is true.
- **E27.** A `rejected` is a result that exists and cannot be used. A visit that contains its `Intake/EventTime` does not have all its results. A `rejected` without that time ends a run (E20), so the time it may belong to is not confirmed.
- **E28.** The key of a result is (group, edge, device, `ResultId`). It is not the record identity of W10. Records with the same key are compared by the datatype and value of their members, without the event `Time` and without `missing_reason`. The conclusion is made on all records with the key and is the same in every order of arrival:

| Records with the key | Conclusion |
| --- | --- |
| all the same | duplicates of one result |
| partial ones and one final content | the final one is used, the partial ones are kept as history |
| only partial ones, not all the same | all are kept |
| two or more different final contents | `result-conflict`; all are kept and none is chosen |

- **E29.** A gap in `SequenceNumber` is a hint, not proof. The specification does not say when the counter wraps or restarts.

### Malformed messages

- **E30.** W22 applies to every `DDATA` of this device, also when no metric carries a v2 field. A message is also malformed when `record_kind` is absent from a metric or differs between metrics; when a `DDATA` says `declaration`; when members and `Intake/` metrics are mixed; when a result lacks a member of the definition or has one with another type; when an intake record does not carry exactly the metrics of its entry with their types, or when one of them has a metric timestamp; when a metric appears twice; when a result has no metric timestamp or different ones. A consumer uses nothing of it, records the refusal, and still counts its `seq`. The number such a message claims is not evidence for any number.
- **E31.** A message with an unknown `record_kind` is not malformed. Its content is not used, and its number ends a run (E20).

## Which Q-wire rules apply

| Rule | Here |
| --- | --- |
| W1, W2 | Apply, with the new reasons above. |
| W3 | Applies to status, quality, and server timestamp: none was received, so none is sent. The metric timestamp follows E7. |
| W4 | No case for the status. The timestamp follows E7. |
| W5 | Does not apply. Every record is complete, and there is no current value. |
| W6 | Applies to members. `Intake/` metrics are checked against this file. |
| W7 | Replaced by E2. |
| W8 | Applies. |
| W9 | Replaced by E4 and E6. A new process start still starts a new stream at 0. |
| W10 to W12 | Apply. Where they say sample or read, read record. |
| W13 | A `DBIRTH` carries no number. The rest is replaced by E2. |
| W14 to W17 | Apply. A record left behind by a changed definition (W16) stays missing and ends a run. |
| W18, W20, W21 | Replaced by E20 to E24. Consecutive numbers alone prove only that nothing was lost after Muninn numbered it. |
| W19 | Applies. |
| W22 | Applies, extended by E30. |
| W23 | Applies. Neither message is evidence, and the number ends a run. |
| W24 | Replaced by E19. |

The two differences listed under "Known deviations" in `q-wire-v2.md` are not allowed here for `vor` and `forseti`: a refused message is recorded, and a number in conflict never counts as delivered. `muninn-confirm` keeps confirming what is stored (C1, C10); a confirmation says nothing about a conflict.

## Consumers

| Consumer | What this contract requires of it |
| --- | --- |
| `vor` | Check `seq`. Cache nothing of a device whose `DBIRTH` carries `record_kind`, also when a later message lacks it. Record a refused message (E30). |
| `sparkplug-governance-lab` JSON bridge | Publish nothing of such a device. |
| `forseti` bridge | Know the registered devices of this contract. Check what a message shows by itself: the numbers, one `record_kind`, no mixture, one timestamp. Carry the group, `record_kind`, `sample_stream`, `sample_seq`, and `is_historical` into the record it writes. |
| `forseti` engine | Check completeness and types against the definition and the intake table. Keep these records out of the period coverage, out of the sample number rule (S12), and out of the event time of other devices. Apply E19 to E29. A result with `IsSimulated` true is not production evidence. |
| `muninn-confirm` | No change expected. It confirms by number. This must be tested with these records. |

None of these changes is made yet.

## Rollout order

1. Deploy every consumer change of the table above on that broker.
2. Register the new device with the bridge (its definition hash) and in Forseti's routing.
3. Turn the joining mode on in Muninn.

A consumer that does not know `record_kind` takes a joining result for a current value.

## Contract tests

Producer and consumers share no code. Each side builds its own payloads from this file. A test of E20 to E24 gives the consumer only the records that arrived, and checks after every one of them that no missing result is in a confirmed stretch.

| Case | Expected |
| --- | --- |
| result with every member | one `DDATA`, all members, one timestamp |
| result without a vehicle after a result with one | the vehicle is missing with `not-provided`; the earlier vehicle is not used |
| same `ResultId` twice | two records; the consumer applies E28 in both orders |
| `SequenceNumber` of 2^64 - 1 | the same digits at the end |
| two torque items match, or the unit is another one | `ambiguous`, `unit-mismatch` |
| batch result, no `Classification`, `ResultId` `NA` | `rejected` with its reason |
| four `through` records with rising times | confirmed from the second to the third, less the delay |
| an `idle` between a result that is not held and the time value of the same message | the `idle` is not a time value; nothing more is confirmed |
| one record of a run is not delivered | two runs; one run when it arrives |
| `lost` or `opened` between two `through` records | two runs |
| a notification is missing and `Republish` is slow | nothing after it gets a number until it is there or `lost` is written |
| a result earlier than the delay allows | `lost` with `time-order`, no more `through` in the stream |
| the store fails | nothing after it is stored or sent (E4); `lost` with `store-failed` when Muninn's queue drops items (E15) |
| a late result from a replaced subscription, with a readable `Time` | sent; no effect on a stretch |
| a `rejected` without a time, including a late one from a replaced subscription | two runs |
| a value of the time item of a replaced subscription | not sent |
| restart, lost store, or an unknown earlier stream | a new stream; no effect on the runs of other streams |
| same identity, different content, after a stretch was confirmed | the stretch is made again without the record |
| unknown `record_kind` | content not used; the number ends a run |
| mixed or missing `record_kind`, or no v2 field at all | malformed and recorded |
| replayed result and `DBIRTH` in `vor` and the JSON bridge | no current value appears |

## Evidence

E21, E23, and E20 without malformed records were written as test code and run in two ways. The code is an unpublished experiment in the Bifrost simulator, not an implementation in Muninn or Forseti.

A made-up server, link, and reader ran 20,000 random runs with messages lost with a signal, overflows that drop old or new events, results in the same millisecond, results sent up to the allowed delay after their `Time`, rejected results with and without a time, late items of a replaced subscription, an `idle` between received items, a store that fails for a while, and killed readers. The consumer got only the records that arrived, some late, some never, some in random order, and was checked at many moments on the way. No missing result was in a confirmed stretch at any of them, and no `rejected` without a time belonged to one.

The same test finds a wrong confirmation when one part of the rule is left out:

| Rule left out | Wrong confirmations (of 20,000) |
| --- | --- |
| reading an `idle` as the last time value again | 354 |
| going on over a `rejected` without a time | 8,431 |
| starting at S1 | 3,542 |
| ending at Sk | 8,976 |
| ignoring missing numbers | 11,027 |
| ignoring `lost` and `opened` | 14,022 |
| ignoring the delay | 692 |

A real Milo 1.1.8 client and server ran 18 cases, each twice. Two cases had no disturbance. The others had cut or silent connections, frozen subscriptions, expired subscriptions, server restarts, or killed readers. The consumer was checked after every record, and again at the end of each run with 300 random record losses. The allowed delay was set to 0, and each result was judged by its event `Time`. No missing result was in a confirmed stretch. The two overflow runs with `discardOldest` set to false also passed. The reader checked that the revised queue size of the time item was 1 and that each time value had status Good.

Conflicts, an unknown kind, and a lower server time were tested with one fixed case each. In the synthetic runs, each received result was checked against the E18 bounds on every side where two time values of its subscription existed. All of them were within those bounds. Not tested: the reaction of E18, a late `Republish`, malformed messages, a server that breaks one of the conditions below, and any server other than Milo.

Decoding of results was tested against the official OPC UA model files with a test server, not with a real controller.

## Limits and open points

The rules hold only when the server meets all of the following conditions. OPC UA does not guarantee this: it orders notifications for one monitored item, not across two items. This must be checked on each device type.

- The server updates `ServerStatus.CurrentTime` for a monitored item. Each value is the server's clock at the moment of sampling. That clock never goes backward, and event `Time` uses the same clock.
- The server puts each event into the subscription queue no earlier than its `Time` and at most `Intake/EventDelayMs` after its `Time`. Results whose `IsGeneratedOffline` is true are an exception.
- The server samples a time value only after the message with the previous time value is complete. Complete means the sequence numbers of that message and all earlier messages are fixed, and all their events are chosen. One message carries at most one value of the time item.
- Any event waiting when the server samples a time value is sent in a message with a lower sequence number than the message carrying the next time value. The same message is not enough. This also holds when the server splits a backlog across several messages.
- The server reports every event it drops with an `EventQueueOverflowEventType`. That report is sent no later than the dropped event must be sent under the condition above. When it represents several events, the earliest one counts.
- The server is not an aggregating server. An aggregating server reports a loss behind it in another way.

Additional limits and open points:

- E18 finds a wrong `Intake/EventDelayMs` only when such a result arrives. Stretches confirmed before that are not taken back.
- In the tests, the server, the tool, and the reader used one clock.
- A stretch is confirmed late, because it needs later values. How late depends on how often a `through` is written.
- Open: the interval of `idle`, how often a time value becomes a `through`, the sampling interval of the time item, the expected time of E17, the queue size and lifetime, the allowed event delay, the clock difference of E25, and the other members of the first governed definition. A server with several tools needs a member that names the tool.
- No message size and no rate was measured for these records.
