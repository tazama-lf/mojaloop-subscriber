# DRPP `topic-event-audit` — five complete transactions, raw Kafka captures

Companion to the DRPP-GP-01 API sample pack shared previously. That pack showed one transaction as it appears on the FSPIOP/ISO 20022 interoperability API. **This pack shows transactions as they appear on the Kafka topic the FRMS will consume** — the same platform, a different surface.

Captured from `topic-event-audit` via Redpanda Console, 11–13 August 2026\.

## What is in each folder

Every folder holds a single file, `raw_messages.json` — a JSON array of the Kafka records for one complete transaction, party lookup through to settlement, **exactly as exported by Redpanda Console**. No fields added, removed or reshaped. Every element retains `partitionID`, `offset`, `timestamp`, `compression`, `isTransactional`, `headers`, `key` (including `rawPayload`) and the complete `value.payload` envelope with `metadata.event` and `metadata.trace`.

Records are ordered by `timestamp`, then partition, then offset. For the four single-partition transactions that is Kafka's own order. For `04_ZMW_to_EGP_partition_split` it is **not** — Kafka guarantees ordering only within a partition, so that sequence is a reconstruction.

| Folder | Corridor | Records | Partition(s) |
| :---- | :---- | ----: | :---- |
| **`01_MWK_to_ZMW_PRIMARY`** | MWK → ZMW via `test-fxp2` | 20 | 2 |
| `02_ZMW_to_MWK` | ZMW → MWK via `test-fxp` | 20 | 11 |
| `03_ZMW_to_MWK_alt` | ZMW → MWK via `test-fxp` | 20 | 7 |
| `04_ZMW_to_EGP_partition_split` | ZMW → EGP via `test-fxp` | 20 | **7 and 10** |
| `05_ZMW_to_KES` | ZMW → KES via `test-fxp` | 20 | 9 |

All five settle successfully (`TxSts: COMM`) with no error records.

`01_MWK_to_ZMW_PRIMARY` is the closest counterpart to the API sample pack — same direction, same structure — so the two can be read directly against each other.

## `raw_topic_slice_partition2.json`

The five folders above are *filtered* to one transaction each. Real consumption is not filtered.

This file is a **contiguous, unfiltered read of partition 2**, offsets 76316–76356, exactly as Console returned it. It contains 41 records spanning **four different transactions interleaved**, one of which is `01_MWK_to_ZMW_PRIMARY`. This is the shape a consumer actually sees on the topic, and is the better artefact to test ingestion and correlation against.

## The transaction lifecycle on this topic

Classify on the `metadata.trace.tags.operation` field:

| Stage | `operation` | Interoperability resource |
| ----: | :---- | :---- |
| 1 | `getPartiesByTypeAndID` | `GET /parties/{Type}/{ID}` |
| 2 | `putPartiesByTypeAndID` | `PUT /parties/{Type}/{ID}` |
| 3 | `postFxQuotes` | `POST /fxQuotes` |
| 4 | `putFxQuotesByID` | `PUT /fxQuotes/{ID}` |
| 5 | `postQuotes` | `POST /quotes` |
| 6 | `putQuotesByID` | `PUT /quotes/{ID}` |
| 7 | `prepareFxTransfer` / `reserveFxTransfer` | `POST /fxTransfers` |
| 8 | `fulfilFxTransfer` / `notifyFxTransfer` | `PUT` / `PATCH /fxTransfers/{ID}` |
| 9 | `prepareTransfer` | `POST /transfers` |
| 10 | `fulfilTransfer` / `commitTransfer` | `PUT` / `PATCH /transfers/{ID}` |

Rejections appear as `putPartiesErrorByTypeAndID`, or as records carrying a `TxInfAndSts.StsRsnInf` status reason.

## Worked example — `01_MWK_to_ZMW_PRIMARY`

transactionId `01KZRP0E6JT2BX5EA20AQPTX6F` (identical in `transferId` and `determiningTransferId`), traceId `aabbe4f1566d2f9c8c8420b098516d0b`, partition 2, offsets 76332–76351, 2026-08-11T15:10:43.518Z → 15:11:14.393Z. Index is the position in the `raw_messages.json` array.

| Idx | Offset | Action | operation | Resource | Form | Source → Destination | Tied to transaction by |
| ----: | ----: | :---- | :---- | :---- | :---- | :---- | :---- |
| 0 | 76332 | start | `getPartiesByTypeAndID` | GET  /parties/{Type}/{ID} | none | test-mwk-dfsp → test-zmw-dfsp | `chain:partyMSISDN` |
| 1 | 76333 | egress | `getPartiesByTypeAndID` | GET  /parties/{Type}/{ID} | none | test-mwk-dfsp → test-zmw-dfsp | `chain:partyMSISDN` |
| 2 | 76334 | start | `putPartiesByTypeAndID` | PUT  /parties/{Type}/{ID} | iso20022 | test-zmw-dfsp → test-mwk-dfsp | `chain:partyMSISDN` |
| 3 | 76335 | start | `postFxQuotes` | POST /fxQuotes | iso20022 | test-mwk-dfsp → test-fxp2 | `tag:anchor` |
| 4 | 76336 | egress | `postFxQuotes` | POST /fxQuotes | iso20022 | test-mwk-dfsp → test-fxp2 | `tag:anchor` |
| 5 | 76337 | start | `putFxQuotesByID` | PUT  /fxQuotes/{ID} | iso20022 | test-fxp2 → test-mwk-dfsp | `tag:anchor` |
| 6 | 76338 | egress | `putFxQuotesByID` | PUT  /fxQuotes/{ID} | iso20022 | test-fxp2 → test-mwk-dfsp | `tag:anchor` |
| 7 | 76339 | start | `postQuotes` | POST /quotes | iso20022 | test-mwk-dfsp → test-zmw-dfsp | `tag:anchor` |
| 8 | 76340 | egress | `postQuotes` | POST /quotes | iso20022 | test-mwk-dfsp → test-zmw-dfsp | `tag:anchor` |
| 9 | 76341 | start | `putQuotesByID` | PUT  /quotes/{ID} | iso20022 | test-zmw-dfsp → test-mwk-dfsp | `chain:quoteId` |
| 10 | 76342 | egress | `putQuotesByID` | PUT  /quotes/{ID} | iso20022 | test-zmw-dfsp → test-mwk-dfsp | `chain:quoteId` |
| 11 | 76343 | start | `prepareFxTransfer` | POST /fxTransfers | other | test-mwk-dfsp → test-fxp2 | `tag:anchor` |
| 12 | 76344 | egress | `prepareFxTransfer` | POST /fxTransfers | iso20022 | test-mwk-dfsp → test-fxp2 | `tag:anchor` |
| 13 | 76345 | start | `fulfilFxTransfer` | PUT  /fxTransfers/{ID} | fspiop | test-fxp2 → test-mwk-dfsp | `chain:conversionId` |
| 14 | 76346 | egress | `reserveFxTransfer` | POST /fxTransfers | iso20022 | test-fxp2 → test-mwk-dfsp | `chain:conversionId` |
| 15 | 76347 | start | `prepareTransfer` | POST /transfers | fspiop | test-mwk-dfsp → test-zmw-dfsp | `tag:anchor` |
| 16 | 76348 | egress | `prepareTransfer` | POST /transfers | iso20022 | test-mwk-dfsp → test-zmw-dfsp | `tag:anchor` |
| 17 | 76349 | start | `fulfilTransfer` | PUT  /transfers/{ID} | fspiop | test-zmw-dfsp → test-mwk-dfsp | `tag:anchor` |
| 18 | 76350 | egress | `notifyFxTransfer` | PATCH /fxTransfers/{ID} | iso20022 | test-zmw-dfsp → test-mwk-dfsp | `tag:anchor` |
| 19 | 76351 | egress | `commitTransfer` | PATCH /transfers/{ID} | iso20022 | test-zmw-dfsp → test-mwk-dfsp | `tag:anchor` |

`tag:anchor` means the record carries `transactionId` / `transferId` / `determiningTransferId` directly. The other values mean the record carries **no** business identifier and was tied back through the chain in characteristic 2 below — 7 of the 20 records here, including the whole party-discovery stage. Note also the two `start` / `egress` records per step (characteristic 4\) and the form changing between them at index 11/12 and 15/16 (characteristic 5).

The other four transactions follow the same shape and are not tabulated; read them from `raw_messages.json`.

## Five characteristics of the stream

These are properties of the records themselves, not visible from the API sample pack.

**1\. The Kafka message key is a trace identifier and is not transaction-scoped.** In this capture every `traceId` covered two distinct transactions. The reliable anchor is the business identifier: `transactionId`, `transferId` and `determiningTransferId` never disagree where more than one is present.

**2\. Four of the ten stages carry no business identifier.** They can be tied back through an identifier chain:

| Stage | Identifier it carries | Resolves through |
| :---- | :---- | :---- |
| `putQuotesByID` | quote id, in the request URL only | `PmtId.TxId` in the `postQuotes` payload |
| `reserveFxTransfer`, `fulfilFxTransfer` | `conversionId` (equals `commitRequestId`) | `conversionId` on the `postFxQuotes` record |
| `getPartiesByTypeAndID`, `putPartiesByTypeAndID` | `partyIdentifier` (MSISDN) | `CdtTrfTxInf.Cdtr` / `Dbtr` MSISDN in the quote payload |

In `01_MWK_to_ZMW_PRIMARY` this chain accounts for 7 of the 20 records, including the whole party-discovery stage. The step table in each folder marks which records these are.

**3\. A transaction is not always confined to one partition.** The payee-side settlement leg — `fulfilTransfer`, `notifyFxTransfer`, `commitTransfer` — is sometimes emitted under a new `traceId` and therefore hashes to a different partition. It is intermittent: two of the transactions examined in this capture, of which `04_ZMW_to_EGP_partition_split` is one.

**4\. Each logical step is written twice**, once on ingress (`metadata.event.action: start`) and once on egress (`egress`). The `transactionType` field can differ between the two records for the same step; `operation` is consistent.

**5\. Message form is mixed.** Most payloads are raw ISO 20022 element trees (`GrpHdr`, `CdtTrfTxInf`, `TxInfAndSts`, `Assgnmt`/`Rpt`). The transfer prepare and fulfil records and the FX transfer callback are FSPIOP-form instead. Some quote records carry both, with the FSPIOP equivalent in a `transformedPayload` object.