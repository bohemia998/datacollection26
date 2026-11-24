# Pipeline verification

Verified: 2026-11-24T15:14:40+00:00

## Record counts per stage

| Stage | Records |
|---|---:|
| collected from api | 1200 |
| published to kafka | 1200 |
| consumed from kafka | 1200 |
| test records added | 4 |
| validated total | 1204 |
| valid records | 1192 |
| invalid records total | 12 |
| invalid real records | 8 |
| invalid test records | 4 |
| records after cleaning | 1192 |
| records stored in sqlite | 1192 |

## Checks

| Check | Result |
|---|---|
| At least 200 records collected | PASS |
| Every collected record was published to Kafka | PASS |
| Every published message was consumed | PASS |
| At least 200 messages published and consumed | PASS |
| Validated = consumed + test records | PASS |
| Valid + invalid = validated | PASS |
| All test records detected as invalid | PASS |
| No test record reached the cleaned dataset | PASS |
| Stored records = cleaned records | PASS |
| Database contains exactly the cleaned artwork ids | PASS |
| No duplicate artwork_id in the database | PASS |
| Repeated loading creates no duplicates and changes nothing | PASS |

## Why the counts differ

- API -> Kafka: 1200 collected vs 1200 published (0 failed deliveries).
- Kafka producer -> consumer: 1200 published vs 1200 consumed (0 messages could not be deserialised; stop reason: expected number of messages reached (1200)).
- Validation: 4 deliberately invalid test records were added, so 1204 records were validated. 8 real records failed at least one rule and were quarantined; all 4 test records were rejected.
- Cleaning: 1192 valid -> 1192 clean records (0 exact duplicates, 0 repeated ids and 0 rows without a start year removed).
- SQLite: 1192 rows stored = 1192 cleaned records (PRIMARY KEY on artwork_id + UPSERT).