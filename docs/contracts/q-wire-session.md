# Q-wire session: a number for every birth

## Status

This file is version 1 of the wire contract between Muninn, an MQTT Sparkplug B 3.0 edge node that reads OPC UA, and its consumers. The owner approved this draft on 2026-12-31 as the basis for implementation. Rollout step 1 is implemented: a session sends the birth number by default since 2027-01-01, and `--no-birth-number` turns it off. `DDEATH`, the birth after the device returns (SB12), births on Muninn's own (SB8), and the number in a single run are not implemented. It counts as accepted when the open items at the end of this file are closed.

The owner is `muninn`. The consumers are the `sparkplug-governance-lab` JSON bridge, `vor`, and the `forseti` bridge.

This file applies together with `q-wire-v3.md` and `q-wire-event-v2.md`. Both files refer to this file. This file changes W9 of `q-wire-v2.md` only as SB10 says.

Change rule: after acceptance, a change to a field or a rule is a new version.

## Why

MQTT keeps the order of messages only within one connection, one topic, and one QoS. After a reconnect, a restart, or a Rebirth, messages of two births can arrive mixed.

Sparkplug gives `seq` and `bdSeq`. `seq` runs from 0 to 255 and wraps. `bdSeq` runs from 0 to 255 and wraps. `bdSeq` appears only in the `NBIRTH` and the `NDEATH`, and it stays the same across a Rebirth. A `DATA` message does not say which `NBIRTH` it belongs to. So a consumer can only guess from times.

`birth_stream` and `birth_seq` say which `NBIRTH` a message belongs to. They are our own properties and are not part of Sparkplug. Sparkplug allows custom properties, and a host that does not know them ignores them.

## Fields

"Metric 0" is the first metric in the list of the payload.

| field | where | type | meaning |
| --- | --- | --- | --- |
| `birth_stream` | property of metric 0 | `String` | Identifies the store that the numbers come from. It is a random UUID, lowercase, with hyphens, 36 characters. It is made when the store is created, not at process start. |
| `birth_seq` | property of metric 0 | `Int64` | Number of the `NBIRTH` that the message belongs to. Its range is 1 to 2^53 - 1. It never wraps. |

## Rules for the producer

- **SB1.** Each `NBIRTH` takes a new `birth_seq`, one higher than the last number from the store. This applies on first connection, on reconnect, on a Rebirth, and on a birth that Muninn sends on its own. A new store starts at 1. When a process starts with an existing store, it skips one number, so the next is two higher. No number is ever used for a second `NBIRTH`. When the largest number is reached, Muninn creates a new stream. Within one MQTT connection, no two `NBIRTH`s carry the same payload timestamp. When the clock gives a time that an earlier `NBIRTH` of this connection already carried, Muninn waits until the clock gives a different time. The timestamp is always the real time of sending, and Muninn never adds to it.
- **SB2.** Muninn writes the number to disk and waits until the disk confirms it (`fsync`) before it publishes the `NBIRTH`.
- **SB3.** If the store is missing or Muninn cannot read it, Muninn creates a new `birth_stream`, raises an alarm, and continues. If a write fails, Muninn creates a new stream at that moment and holds the stream and its numbers in memory; this is the only exception to SB2. When writes succeed again, Muninn saves this current stream and its last number. While it runs, it never returns to the old stream. If Muninn exits before writes succeed again, the next start reuses the old stream in the store; the numbers it takes remain new, and the consumer sees a stream change. Collection does not stop. Every run mode has a default location for the store. One store belongs to one running Muninn. To restore an old copy, delete the store instead; Muninn then starts a new stream.
- **SB4.** Every `NBIRTH`, `DBIRTH`, `NDATA`, `DDATA`, and `DDEATH` carries both properties on metric 0, and on no other metric. Muninn adds them after it has put the metrics in their final order (W29). Muninn sends no such message without a metric, and refuses a definition without members.
- **SB5.** All messages listed in SB4 sent from one `NBIRTH` until the next carry the birth number of that `NBIRTH`. A replayed message carries the current birth number, not the one under which the record was created. It keeps its `sample_stream` and `sample_seq`.
- **SB6.** The two properties are not part of the content of a record (W11, W23). They are not v2 fields (W22), and they are not a sample number.
- **SB7.** On an `NCMD` `Node Control/Rebirth` = true, Muninn starts no further DATA and no further replay, except a message already being sent. It sends `NBIRTH` and all `DBIRTH`s with the same `bdSeq` and a new `birth_seq`, and then resumes. All requests waiting when a birth begins are satisfied by that single birth. Requests that arrive after a birth begins are satisfied together by one additional birth.
- **SB8.** A birth, including one requested by a Rebirth, uses the last verified definition. A Rebirth does not wait for a new verification.
  - Muninn runs verification at process start, on every new connection, and every 60 seconds. Verification does not hold up the session. At most one verification runs at a time. On a new connection, the birth waits for the verification result and for the checks of the attestations in use. Without an answer within 5 seconds, or when the registry cannot be read, Muninn uses the last verified definition. After a mismatch, the birth waits until the mismatch clears or is confirmed. If no answer arrives within 5 seconds, the wait after a mismatch does not end. When a new connection finds a verification under way, it does not start another, and the result of that verification applies to the connection. A check of the attestations in use that is under way also applies, and a further read for that check starts only as described below for reads that do not return. A verification or check already scheduled after a mismatch or a refusal is not brought forward. At process start, inputs that cannot be verified are rejected, for any reason.
  - When a valid definition has changed under the same version, Muninn raises an alarm. It uses the new definition from the next birth. DATA and replay use the definition of the current birth. Once births on Muninn's own are enabled (rollout step 3), Muninn sends a birth on its own.
  - At a birth with another definition, stored samples read under the old definition cannot be sent. Muninn raises an alarm with their numbers. It sends them if the old definition returns while they are still stored.
  - A check reports "cannot read" when a file is missing, reading fails, or there is no answer within 5 seconds. This includes the key file, the policy file, and any required attestation. Muninn raises an alarm and continues with the last verified definition. An operating setting limits how long this continues, counted from the first failure. By default, there is no limit. The period when the registry cannot be read ends only when verification succeeds or when its only failure is an expired head attestation, and when every check of the attestations in use can read its file. An older read that passes does not end that period while a later read of the same check has no answer. A verification that takes longer than 5 seconds first counts as "cannot read". Its later result still applies, and Muninn does not clear a prior mismatch until that result arrives. Removing a file is therefore not a revocation. To revoke, an operator removes the key or the grant from the file. An empty key file or the policy `{"default":"deny","rules":[]}` revokes everything. A missing key or grant counts as "does not match".
  - A check reports "does not match" when the files can be read, but a digest, a signature, a key, a grant, the format, the head version, or the device is not right. A registry being written can appear this way for a moment. Muninn reports "does not match", not "cannot read", when something other than a regular file (such as a directory or a pipe) is in place of a registry file. On a mismatch, Muninn raises an alarm and verifies again after 5 seconds. Only three mismatches in a row confirm the mismatch. A "cannot read" result resets the count of consecutive mismatches, but it does not release the birth of a new connection. Only a later verification or check that finds no mismatch releases it. After three mismatches in a row, Muninn sends an `NDEATH`, if connected, and stops. Once the mismatch is confirmed, Muninn starts no more DATA before `NDEATH`; a DATA message already being sent may still go out.
  - Independently of verification, Muninn checks the attestations in use on every new connection, every 60 seconds, and when one is replaced. It checks them against the key file and the policy file separately and reads the files anew each time. No verification result clears a refusal from either check. Each check counts its own refusals, and three in a row, 5 seconds apart, end the session. When an attestation is replaced, its count resets to zero, but a refusal still holds back the birth until the check of the new attestation passes. A read that never returns cannot be stopped. Muninn starts a second read of the same check after about one minute and a third after about two more; a new connection can bring each forward by up to half a minute. It never keeps more than three unreturned reads per check. When the third read has no answer within 5 seconds, Muninn raises an alarm, and it reads again as soon as one of them returns.
  - An unfinished publication counts as "cannot read" when all of these hold: the head has moved while its attestation has not; Bifrost's publication journal names that exact head; and the attestation is byte for byte the one Muninn verified last. The alarm asks for `mapping recover`. Muninn checks the keys and grants of the release in use separately throughout, so a revocation ends the session even during an unfinished publication.
  - Anything verified with an attestation once is not accepted without one later by the same process.
  - A head floor file is kept by the operator and holds the highest head version trusted so far. When a head floor file is used, the process also remembers the highest version it read or wrote. A lost, damaged, or unwritable record counts as "cannot read". Muninn raises the record only after every other check passes, and before it uses the new head.
  - Muninn raises an alarm 30 days, 7 days, and 1 day before the head attestation expires.
    - After the head attestation expires, a running session raises an alarm and continues with the last verified definition. The operating setting for "cannot read" does not limit this while the expiry is the only failure. It applies when the registry also cannot be read. A new process is rejected.
    - An attestation signed more than 24 hours ahead of the clock counts as "does not match". If it is byte for byte the attestation Muninn verified last, the clock went back, and Muninn raises an alarm and continues.
  - SB7 and SB8 are deployed together.
- **SB9.** The first `bdSeq` is 0. It increments by 1 for every CONNECT packet Muninn sends, including when the connection fails, and wraps from 255 to 0. Muninn stores it in every run mode, so a process restart does not repeat it. After a failed or lost connection, Muninn waits at least one second before the next CONNECT. `bdSeq` does not change on a Rebirth. If Muninn cannot store it, Muninn counts in memory and raises an alarm; until that is repaired, the edge does not meet the Sparkplug rule. The `NDEATH` carries `bdSeq` only, with the time it was built, and no birth number, because the Will is registered before the `NBIRTH` exists.
- **SB10.** Muninn treats the device as lost when the OPC UA connection has been down for a set time. The set time is a setting with a default of 10 seconds. That default does not come from a measurement. It then sends a `DDEATH` for the device with QoS 0, not retained. Until then, cycles still produce missing readings as before. After the `DDEATH`, Muninn sends no DATA and no replay for this device. It runs no read cycle and creates no sample record, so W9 assigns no number for this period. A single unreadable member is a missing reading and never a `DDEATH`. Without a device, there is no `DDEATH`: Muninn continues sending missing readings, and the process does not stop. Joining devices follow `q-wire-event-v2.md`, E35.
- **SB11.** A `DDEATH` carries exactly one metric: the first member, in definition order, declared by the device's `DBIRTH`. The metric carries its name, its datatype, `is_null`, the time Muninn builds the message, and the two birth properties. The payload carries the time it is sent. This metric is not a reading, and W1 to W7 and W25 to W36 do not apply to it. It has no `sample_stream`, `sample_seq`, `is_historical`, `definition_sha256`, `missing_reason`, `timestamp_origin`, `record_kind`, `Quality`, or `ua_statuscode`. The message takes the next `seq`. Sparkplug neither requires nor forbids this metric.
- **SB12.** When the OPC UA connection returns, Muninn sends `NBIRTH` and then `DBIRTH` on the same MQTT connection, with the same `bdSeq` and a new `birth_seq`, before any DATA. It then plans the replay again, as after a new MQTT connection. It does not send a `DBIRTH` alone, because Sparkplug expects the `DBIRTH` immediately after the `NBIRTH`. A Rebirth while the device is dead sends the `NBIRTH` without the `DBIRTH`.
- **SB21.** A single run (one cycle) uses the same session as a continuous run: Will, `NCMD` subscription, stored numbers, births, DATA, and an `NDEATH` at the end.
- **SB22.** When Muninn waits for a Primary Host, it keeps two times for that host: the highest time of any accepted STATE, and the time of the last accepted online STATE. It accepts an online STATE only when its time is equal to or later than the first. It accepts an offline STATE only when its time is equal to or later than the second. A rejected STATE changes neither time. A reconnect does not reset them. Sparkplug requires only a comparison with the previous STATE. Keeping the highest time is stricter and is Muninn's own rule. With it, a late offline STATE does not lower the bar for an old online STATE.
- **SB23.** Test tools that act as a host send an `NCMD` with QoS 0, not retained, and without `seq`.

## Rules for the consumer

- **SB13.** A consumer reads the properties from metric 0 before it skips or filters any metric. Then this table applies:

  | metric 0 | other metrics | result |
  | --- | --- | --- |
  | both valid | none | numbered |
  | none | none | no number |
  | both valid | also carry them, with the same values | faulty |
  | one of the two keys appears twice in the property set of a single metric | any | faulty |
  | anything else, for example only one of the two, a wrong type, a value out of range, a null, or the properties only on another metric | any | faulty |

- **SB14.** For each edge, a consumer is set to require the number or not. It never decides this from the messages. When the number is required, a message without a number is faulty. A consumer that requires the number never falls back to judging without it.
- **SB15.** A consumer that requires the birth number uses no value from a faulty message, records it, raises an alarm, and does not count its `seq`. Because a faulty message can be a birth or a death, the consumer does not continue as if nothing arrived; it sets the edge to STALE and requests a Rebirth. This check runs before W22. A message that is malformed only under W22 still counts its `seq`, as before.
- **SB16.** Within one `birth_stream`, the larger `birth_seq` is the later birth. `birth_seq` numbers can have gaps; a gap means nothing.
- **SB17.** Two different streams have no order. A consumer must not decide which one is current from times or from the order of arrival alone. The JSON bridge asks the edge with a Rebirth; its contract has the steps.
- **SB18.** A consumer that does not require the birth number may ignore both properties and keep its current session rules, except where SB20 requires it to read them. It must not reject a message only because the properties are missing or faulty. If it uses the birth number to tell which birth a message belongs to, SB24 applies. Leaving a message out under SB24 is not a rejection under this rule.
- **SB19.** A `DDEATH` counts its `seq`. The consumer ends the device immediately, even when an earlier `seq` is still missing, and does not treat its metric as a value or a missing reading. DATA of the same session with a later `seq` is rejected until a new `DBIRTH`. Late DATA with an earlier `seq` is still accepted as a record, but never as the current value. A `DBIRTH` with an earlier `seq` does not bring the device back. The end time is the payload timestamp of the `DDEATH`.
- **SB20.** When an `NBIRTH` repeats the current `bdSeq`, a consumer that judges by `bdSeq` reads the birth number. A valid larger `birth_seq` in the same stream is a new birth and not a fault, even when the consumer saw no `NCMD`. In every other case, the consumer keeps its current rule. The same `bdSeq` alone does not prove the same connection, because `bdSeq` wraps.
- **SB24.** A consumer that does not require the birth number, but uses a valid one to tell which birth a message belongs to, decides this before the message changes any state.
  - (a) A message with the birth number of the last accepted `NBIRTH` belongs to the current birth. This is checked first.
  - (b) A message belongs to an earlier birth when it has the birth number of the `NBIRTH` accepted just before the last one. It also belongs to an earlier birth when it is in the same stream as the last accepted `NBIRTH` or the one just before it and has a smaller `birth_seq` than that `NBIRTH`. Such a message, including an `NBIRTH`, does not change the values, the `seq`, or the death or return of a device in the current birth. A consumer that keeps records may write it as a record or a death of its own birth when it still knows that birth. Otherwise the consumer leaves it out and may count it.
  - (c) A message other than an `NBIRTH` with a larger `birth_seq` in the stream of the last accepted `NBIRTH` shows that the consumer has not seen its `NBIRTH`. The consumer does not add it to the current birth. An `NBIRTH` in the same stream with a smaller `birth_seq` than a message already seen this way does not start normal processing again. When that message is a `DDEATH`, a later `NBIRTH` with the same birth number, and a `DBIRTH` of that birth sent before the `DDEATH`, do not bring the device back.
  - (d) Every other birth number has no order (SB17). The consumer keeps its current session rules.

## Consumers

| consumer | what this file requires | needed before Muninn sends the birth number | needed before Muninn sends a `DDEATH`, a birth after the device returns (SB12), or a birth on its own (SB8) |
| --- | --- | --- | --- |
| JSON bridge | require the number per edge (SB13 to SB17), SB19 | nothing; today it ignores the two properties | SB19 |
| `vor` | SB18, SB19, SB24 (implemented in vor#34) | nothing; without that change it ignores the two properties | SB19 |
| `forseti` bridge | SB18, SB19, SB20, SB24 (implemented in forseti#90); without that change it refuses a `DDEATH` and ends the session as `session-ambiguous` when an `NBIRTH` repeats the `bdSeq` without an `NCMD` | nothing; without that change it ignores the two properties | SB19 and SB20 |

On 2026-12-31, a comparison of the same input with and without the two properties showed that the birth number alone changed no output of the JSON bridge or the `forseti` bridge: 301,864 messages for the JSON bridge and 234,438 frames for the `forseti` bridge, with 0 differences. The comparison did not cover a `DDEATH`, a JSON bridge input that carries the Q-wire v2 properties at the same time, or a real broker. On 2027-01-01, a second comparison used 7,000 messages that Muninn sent through HiveMQ CE with the Sparkplug Aware extension 4.33.16 and 82 birth certificates that the extension published, with the Q-wire v2 properties present. The JSON bridge, the `forseti` bridge, and `vor` gave 0 differences, even when 2% of the `DDATA` was left out and 2% changed places. This comparison did not cover lost births or deaths, or a message that arrives after a later birth, where the number is meant to change the result.

## Rollout order

1. Muninn sends the birth number. This does not wait for the consumers.
2. Deploy SB19 in all consumers and SB20 in the `forseti` bridge.
3. Muninn sends `DDEATH`, the birth after the device returns (SB12), and births on its own (SB8).
4. For each edge, set the JSON bridge to require the number. The edge must send the number and answer a Rebirth request (SB7).

Going back is the reverse: first take back the setting of step 4, then stop the messages of step 3 in Muninn, then take back the consumer changes of step 2, and last stop sending the birth number of step 1. A consumer that lacks SB19 or SB20 must not run while Muninn still sends the messages of step 3. Muninn must not stop sending the number of step 1 while an edge is set to require it.

## Contract tests

| case | expected |
| --- | --- |
| New store, then a process restart | The first number is 1; the restart skips one number. |
| First start, reconnect, Rebirth, own birth | Each `NBIRTH` has a larger number, and all messages after it carry it. |
| The clock gives the same time for two births of one connection, or goes back to a time already used | Muninn waits, and the two `NBIRTH`s carry different payload timestamps, each the real time of sending. |
| Process killed between the write and the publish | The number is not used again; the next is larger. |
| Store deleted | New `birth_stream`, alarm, and collection goes on. |
| Store not writable, then writable again | New `birth_stream` in memory, alarm, and collection goes on. Then the same stream is stored. |
| Replayed record after a reconnect | Current `birth_seq` and original `sample_seq`. |
| Metrics put in time order | The properties are on the metric that is first in the sent list. |
| `NDEATH` | `bdSeq` only. |
| Two Rebirth requests wait before a birth begins | one new birth |
| A Rebirth request arrives after a birth has begun | one more birth with a larger number; no DATA between an `NBIRTH` and its `DBIRTH`s |
| Primary Host sends online at 100, offline at 200, offline at 120, online at 150 | the last one is rejected |
| Single run | Will, birth, DATA, and `NDEATH` like a session |
| Registry not readable at a Rebirth | Birth with the last verified definition, and an alarm. |
| Definition no longer matches | Alarm, two more checks, `NDEATH`, and the end. A Rebirth in between uses the last verified definition. |
| Two mismatches, then a valid registry | The session goes on. |
| New connection while the registry does not match | No birth until the mismatch clears or is confirmed. |
| Head attestation expires while Muninn runs | Alarm, and the session goes on. A new start is rejected. |
| A file is missing and the grant is gone | Counts as a mismatch. |
| The head attestation has expired and the head version went back | Counts as a mismatch. |
| A Rebirth request arrives during a read | That sample is not sent before the birth. With a reconnecting session it follows as a replay. |
| Publication stopped between the head and its attestation | Alarm, and the session goes on. With a revoked key, the session ends. |
| Head floor file deleted while Muninn runs | Alarm, and no new head is used. |
| OPC UA down for longer than the set time, then back | One `DDEATH` with one null metric, no `DATA`, then `NBIRTH`, `DBIRTH`, `DATA`, and the stored records as replays. |
| OPC UA down for longer than the set time, no device | Missing readings in `NDATA`; the process does not end. |
| One member cannot be read | Missing reading, no `DDEATH`. |
| Rebirth while the device is dead | `NBIRTH` without `DBIRTH`. |
| Consumer: each faulty form of the table in SB13 | No value used, recorded, alarm, edge STALE, and a Rebirth request when the number is required. |
| Consumer: `DDEATH`, then `DATA` of the device, then a new birth | `DATA` is refused, then accepted after the `DBIRTH`; the null metric appears nowhere as a value. |
| Consumer: `DDEATH` with `seq` 4 arrives before DATA with `seq` 3 | device ends at once; the DATA is kept as a record and is never the current value |
| Consumer that uses the birth number: a `DATA`, `DBIRTH`, or `DDEATH` from an earlier birth arrives after the new `NBIRTH` and `DBIRTH` | Current values, current `seq`, and the device state in the current birth do not change. |
| Consumer that uses the birth number: a `DBIRTH` with a larger `birth_seq` in the same stream arrives without its `NBIRTH` | Not added to the current birth; handled as a missed `NBIRTH`. |
| Consumer that uses the birth number: births 10 and 11 of stream A, then birth 1 of a new stream B, then a late `DDEATH` of birth 10 of stream A | The device stays alive in the current birth. |
| Consumer that uses the birth number: the `DDEATH` of birth 11 arrives before the `NBIRTH`, `DBIRTH`, and `DATA` of birth 11 | The device stays dead; the `DATA` is never the current value. |
| Consumer that ignores the number | Same result with and without the two properties. |

## Open before acceptance

- The TCK has not been run against a `DDEATH` with this metric. If it rejects the metric, SB11 changes before acceptance.
- No joining controller has been tested.

## Limits

- If an old copy of the store is put back without deleting it, numbers can repeat. A consumer can then show wrong values for a short time until it notices.
- SB24 does not say how many earlier births a consumer remembers. A consumer that remembers one loses the record of a message that arrives after two later `NBIRTH`s. How often this happens was not measured.
- The numbers do not show how many messages were lost. `seq` and `sample_seq` do that.
- The properties add about 74 to 76 bytes to a message, measured with 20 members of type `Double`.
- The official Sparkplug TCK 3.0.0 has an error in its optional check of property types: it compares the datatype code with the protobuf field number. A `String` property therefore fails there, although it follows the specification.
- No host of another vendor was tested, except the Tahu host library: it read these messages without a fault and asked for no Rebirth.
