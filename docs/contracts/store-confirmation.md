# Store confirmation v1

## Status

- Version: 1
- Date: 2026-12-24
- Owner: muninn
- State: accepted on 2026-12-25. Implemented and merged in `yggdrasil-iiot/muninn#20`. No versioned jar has been released. A change to the message or to a rule is a new version.
- Producer: `muninn-confirm` in `confirm/`. It is its own Maven project and jar. It shares no code with `muninn.jar`, because Muninn runs at the edge and must not carry a Kafka client.
- Consumer: Muninn with `--reconnect --store ... --confirm`.
- Dependencies: Q-wire v2 (`q-wire-v2.md`, `sample_stream` and `sample_seq`) and the Forseti bridge's public topics `ot.messages` and `ot.dead-letter`.

## Why

Sparkplug data is QoS 0. Muninn can replay what a detected disconnection may have lost, but it cannot see a sample that disappeared while its broker connection stayed up, or while only the bridge or Kafka was down.

The alternative considered was that the bridge publishes a Sparkplug `STATE`. It was not chosen because the Forseti bridge publishes nothing to MQTT by design, and because `STATE` says that a process is up, not that a sample was stored.

## Topic and message

- Topic: `yggdrasil/stored/v1/<edge>/<device>`, one per device, QoS 1, not retained.
- The topic lies outside `spBv1.0/` and is not an `NCMD`.
- The Sparkplug group is not in the topic because `ot.messages` does not carry it. The stream UUID tells devices of different groups apart.
- Message: one JSON object per sample stream.

Fields:

- `version`: integer `1`.
- `sample_stream`: the stream UUID.
- `stored`: array of `[from, to]` pairs of sample numbers, both ends inclusive, ascending, not touching each other, possibly empty.
- `unborn_publish_ts`: optional, epoch ms.

Example:

```json
{
  "version": 1,
  "sample_stream": "0f8fad5b-d9cb-469f-a165-70867728950e",
  "stored": [[0, 411], [415, 980]],
  "unborn_publish_ts": 1798100000000
}
```

The message uses ranges instead of one highest number. A sample that can never arrive (deleted at the retention limit, unreadable on disk) would hold a single number back forever.

`unborn_publish_ts` is the newest payload timestamp (Muninn's clock) of a `DDATA` of this stream that the bridge put on `ot.dead-letter` with reason `birthless` or `missing-birth`. After a bridge restart, the bridge has no birth for a running session. Nobody else would ask the edge for one.

## Rules for the confirmer

- C1. The confirmer confirms a sample number only after reading its record back from `ot.messages`. It does not judge the sample. A record there is stored, whatever its quality.
- C2. Records without a sample number (Q-wire v1) are skipped.
- C3. Each message holds at most 256 ranges. A change is published with the newest ones. The periodic refresh publishes all ranges, in several messages if needed.
- C4. The confirmer publishes a stream when it changed, at most every `--interval-ms` (default 1000). It publishes every known stream again every `--refresh-ms` (default 10000), since a confirmation may be lost.
- C5. The confirmer commits no offsets and keeps no file. At start it reads both topics from `--lookback-ms` before now. Streams with no record in that time are forgotten.
- C6. The confirmer writes nothing to Kafka.
- C7. When MQTT is away, the confirmer reconnects with a delay of 1 s doubling to 30 s.
- C8. An edge or device name that contains `/`, `+`, or `#` is skipped.

## Rules for Muninn

- C9. A confirmation never deletes a record. Only `--store-max-bytes` and `--store-max-age` do.
- C10. Confirmed numbers only accumulate. A later message with fewer numbers takes nothing back.
- C11. A message that is not in this exact format is ignored whole and logged. That includes unknown fields, duplicate keys, text after the object, a `sample_stream` that is not a lowercase UUID, and more than 256 ranges.
- C12. A confirmation of the current stream with a number not yet read is ignored whole and logged.
- C13. A confirmation of a stream of which the store holds nothing is ignored.
- C14. A stored sample is sent again as a replay (`is_historical`, original stream and number) when it is unconfirmed, its retry time is over since it was last sent, and some other sample was newly confirmed after it was last sent. A stored sample of an earlier process that this process has not sent yet is due at the first confirmation of anything new.
- C15. Retry time is `--confirm-retry` (default 30 s) and doubles with each send up to 64 times. The last condition in C14 means that when no confirmation arrives at all, the consumer side is down and nothing is repeated.
- C16. When `unborn_publish_ts` is later than the current birth, Muninn ends the session (`NDEATH`) and opens a new one with the next `bdSeq` and a new birth. It does so at most once per 10 s, doubling to 300 s until something is confirmed again. The same or an older `unborn_publish_ts` is never answered twice.
- C17. Confirmed numbers are saved to the store's `meta.json` at most every 5 s. After a crash a few samples may be sent again. Consumers remove duplicates by stream and number.

## What it does not say

- A confirmation does not say a sample was judged, or that it is still in Kafka. Kafka's retention is separate.
- There is no authentication in the message. Whoever may publish on the topic can make Muninn skip repeats or open new sessions, but cannot delete data. Restrict the topic with broker ACLs (publish: the confirmer only).
- Samples lost before the confirmer's lookback stay unconfirmed and are sent again until the retention limit. `--lookback-ms` should therefore be at least Muninn's `--store-max-age`.

## Running the confirmer

```sh
java -jar confirm/target/muninn-confirm.jar --kafka host:9092 --mqtt tcp://host:1883 --lookback-ms 86400000
```

Optional arguments: `--messages-topic`, `--dead-letter-topic`, `--interval-ms`, `--refresh-ms`, `--client-id`.

Exit codes:

- `0`: after a stop signal.
- `1`: on a failure it cannot wait out.
- `2`: on wrong arguments.
