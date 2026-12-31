# Q-wire event v2: shared test cases

## What this is

`q-wire-event-v2-cases.json` holds test cases for the contract `q-wire-event-v2.md` (draft, 2026-12-25). It is test data only. The definition, the IDs, and the values are made up.

The file adds no rule. When the file and the contract differ, the contract is right.

The file says what a message means, not its bytes. Each side builds its own payloads from it with its own code, as the contract asks. No code is shared.

Muninn sends these records only with `--joining-results`, which is for tests. `vor`, the `sparkplug-governance-lab` JSON bridge, and `forseti` read them and test these cases with their own code.

## How to use it

A consumer keeps a copy of the JSON file and records its SHA-256 next to its tests, as it does with `q-wire.md`. `contract_sha256` is the SHA-256 of the contract text with LF line ends. When the contract text changes, a test in Muninn fails. Check every case again before you update `contract_sha256`.

For a message case, send an NBIRTH with the bytes of `governed_definition`, then the `dbirth`, then the message. `is_null`, `is_historical`, and `timestamp` are absent when they do not apply. After every message, whatever `expect` says, no current value appears and the `seq` of the message counts. A malformed message is recorded as refused.

For a set, give the consumer all messages, in any order. `missing`, `conflict`, and `not_understood` list the numbers that the consumer shows in that way, and `refused` is the number of malformed messages. In a visit, `contains_rejected` true means that a `rejected` has its `Intake/EventTime` between `from` and `to`, both inclusive (E27). In no set does a consumer conclude that no result is missing (E33).

A record in `results` is a short form: `time` is the timestamp of every member, and the types come from the definition. Every order of the records gives the same conclusion. `used` lists the positions of the records that carry the content used. The names `one-result`, `final-used`, and `partials-kept` are labels of this file. The contract only names `result-conflict`.

The test `QWireEventCasesTest` in Muninn encodes and decodes every message with Tahu. It checks every expected outcome against the rules, which it writes a second time.

## What the file contains

| key | count | content |
| --- | --- | --- |
| `dbirth` | 1 | The declaration of every member and every intake metric (E2) |
| `messages` | 78 | Single messages with `expect` `accepted`, `malformed`, or `not-understood` (E3 to E17, E30 to E32, W22) |
| `same_number` | 6 | Two messages that claim one number, with `same-record` or `conflict` (W11, W14, W23, E5) |
| `sets` | 12 | Messages of one device and what they show about their numbers, and visits (E4, E27, E30, E31, E33, E34, W23) |
| `results` | 14 | Results with one `ResultId` and the conclusion (E28) |

## Values taken from OPC UA

| member | type on the wire | source |
| --- | --- | --- |
| `ResultId`, `IsPartial`, `IsSimulated` | `String`, `Boolean`, `Boolean` | `ResultMetaDataType` in OPC 40001-101 |
| `ResultEvaluation` | `Int32` | `ResultEvaluationEnum` in OPC 40001-101; 1 is `OK`, 2 is `NotOK` |
| `SequenceNumber` | `String` | `JoiningResultMetaDataType` in OPC 40450-1; the source is `UInt64` |
| `VehicleId`, `JointId` | `String` | `AssociatedEntities` in OPC 40450-1, entity types 20 (vehicle) and 23 (joint) |
| `Torque` | `Double` | `OverallResultValues` in OPC 40450-1, the final torque in newton metres |

## Not covered

- What Muninn does with OPC UA notifications (E11 to E17): a missing notification, a failed store, a replaced subscription. These are tests of Muninn itself.
- How `forseti` assigns a result to a vehicle.
- Several edge nodes or sessions, and the order of births and deaths.
- The birth number and the `DDEATH` (`q-wire-session.md`, E35, E36). No message in this file carries a birth number. A consumer that does not require the number judges every case as written (SB18).
