# Q-wire event v1: shared test cases

## What this is

`q-wire-event-v1-cases.json` holds test cases for the contract `q-wire-event.md` (accepted 2026-12-25). It is test data only. The definition, the IDs, and the values are made up.

The file adds no rule. When the file and the contract differ, the contract is right.

The file says what a message means, not its bytes. Each side builds its own payloads from it with its own code, as the contract asks. No code is shared.

Muninn does not send these records yet. No consumer reads them yet.

## How to use it

A consumer keeps a copy of the JSON file and records its SHA-256 next to its tests, as it does with `q-wire.md`. `contract_sha256` is the SHA-256 of the contract text with LF line ends. When the contract text changes, a test in Muninn fails. Check every case again before you update `contract_sha256`.

For a message case, send an NBIRTH with the bytes of `governed_definition`, then the `dbirth`, then the message. `is_null`, `is_historical`, and `timestamp` are absent when they do not apply. After every message, whatever `expect` says, no current value appears and the `seq` of the message counts. A malformed message is recorded as refused.

For a sequence, give the consumer the records one by one in the order of `steps`. Compare the confirmed stretches after each one. A step with `never_arrives` is a record that Muninn stores and the consumer never gets. Skip it. The end result is the same in every other order of arrival.

A record of a sequence is a short form. All its metrics share the stream, the number, and `record_kind`. `time` is the metric timestamp of a result. Types come from the definition and from the intake table of the contract. A record with `malformed` true is a malformed message.

`after` and `before` are the ends of a confirmed stretch. Both are exclusive. In a visit, `clock_difference_ms` null means that the difference is not known. `covered` is the answer to E25. `contains_rejected` true means that the visit does not have all its results (E27).

In `results`, every order of the records gives the same conclusion. `used` lists the positions of the records that carry the content used. The names `one-result`, `final-used`, and `partials-kept` are labels of this file. The contract only names `result-conflict`.

The test `QWireEventCasesTest` in Muninn encodes and decodes every message with Tahu. It checks every expected outcome against the rules, which it writes a second time.

## What the file contains

| key | count | content |
| --- | --- | --- |
| `dbirth` | 1 | The declaration of every member and every intake metric (E2) |
| `messages` | 67 | Single messages with `expect` `accepted`, `malformed`, or `unknown-kind` (E3 to E18, E30, E31, W22) |
| `same_number` | 6 | Two messages that claim one number, with `same-record` or `conflict` (W11, W14, W23, E5) |
| `sequences` | 25 | Records in order of arrival with the confirmed stretches after each one, and visits (E12 to E27) |
| `results` | 13 | Results with one `ResultId` and the conclusion (E28) |

## Values taken from OPC UA

| member | type on the wire | source |
| --- | --- | --- |
| `ResultId`, `IsPartial`, `IsSimulated` | `String`, `Boolean`, `Boolean` | `ResultMetaDataType` in OPC 40001-101 |
| `ResultEvaluation` | `Int32` | `ResultEvaluationEnum` in OPC 40001-101; 1 is `OK`, 2 is `NotOK` |
| `SequenceNumber` | `String` | `JoiningResultMetaDataType` in OPC 40450-1; the source is `UInt64` |
| `VehicleId`, `JointId` | `String` | `AssociatedEntities` in OPC 40450-1, entity types 20 (vehicle) and 23 (joint) |
| `Torque` | `Double` | `OverallResultValues` in OPC 40450-1, the final torque in newton metres |

## Not decided by the contract

The contract leaves these open, so the file has no case for them.

- Whether a missing `IsPartial` and `IsPartial` false are the same content for E28.
- A message with an unknown `record_kind` whose number is also broken.
- A valid message that claims the number of an earlier malformed one.
- A live message that carries `definition_sha256`.
- A `sample_stream` that is not a lowercase UUID, an `Intake/ConfigSha256` that is not 64 hex characters, and a negative `Intake/EventDelayMs`.
- Different values of `Intake/EventDelayMs` in one run.

## Not covered

- What Muninn does with OPC UA notifications (E11 to E18): a missing notification, a failed store, a replaced subscription. These are tests of Muninn itself.
- How `forseti` assigns a result to a vehicle.
- Several edge nodes or sessions, and the order of births and deaths.
