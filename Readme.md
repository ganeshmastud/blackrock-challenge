# BlackRock Retirement Savings API

## Setup

```bash
pip install fastapi uvicorn
python blackrock_api.py
# Server runs at http://localhost:8000
```

---

## Endpoint 1 — Transaction Parser
`POST /blackrock/challengeN/transactions:parse`

Enriches each expense with **ceiling** (next multiple of 100 ≥ amount) and **remanent** (ceiling − amount).

### Request
```json
{
  "transactions": [
    {"date": "2023-10-12 20:15:30", "amount": 250},
    {"date": "2023-02-28 15:49:20", "amount": 375},
    {"date": "2023-07-01 21:59:00", "amount": 620},
    {"date": "2023-12-17 08:09:45", "amount": 480}
  ]
}
```

### Response
```json
{
  "transactions": [
    {"date": "2023-10-12 20:15:30", "amount": 250, "ceiling": 300, "remanent": 50},
    {"date": "2023-02-28 15:49:20", "amount": 375, "ceiling": 400, "remanent": 25},
    {"date": "2023-07-01 21:59:00", "amount": 620, "ceiling": 700, "remanent": 80},
    {"date": "2023-12-17 08:09:45", "amount": 480, "ceiling": 500, "remanent": 20}
  ]
}
```

---

## Endpoint 2 — Transaction Validator
`POST /blackrock/challengeN/transactions:validator`

Validates transactions against wage and business rules. Returns **valid** and **invalid** lists.

**Validation rules:**
1. Negative amounts → invalid
2. Remanent must not exceed wage
3. Ceiling must equal `ceil(amount / 100) * 100`
4. Remanent must equal `ceiling − amount`
5. Duplicate (date + amount) → invalid

### Request
```json
{
  "wage": 50000,
  "transactions": [
    {"date": "2023-01-15 10:30:00", "amount": 2000, "ceiling": 300, "remanent": 50},
    {"date": "2023-03-20 14:45:00", "amount": 3500, "ceiling": 400, "remanent": 70},
    {"date": "2023-06-10 09:15:00", "amount": 1500, "ceiling": 200, "remanent": 30},
    {"date": "2023-07-10 09:15:00", "amount": -250, "ceiling": 200, "remanent": 30}
  ]
}
```

### Response
```json
{
  "valid": [
    {"date": "2023-01-15 10:30:00", "amount": 2000.0, "ceiling": 300.0, "remanent": 50.0},
    ...
  ],
  "invalid": [
    {"date": "2023-07-10 09:15:00", "amount": -250.0, "ceiling": 200.0, "remanent": 30.0,
     "message": "Negative amounts are not allowed"}
  ]
}
```

---

## Endpoint 3 — Temporal Constraints Filter
`POST /blackrock/challengeN/transactions:filter`

Applies **q**, **p**, **k** period rules and returns enriched + filtered transactions.

### Processing order per transaction:
1. Compute ceiling & base remanent
2. **q periods**: if transaction date falls in a q period, *replace* remanent with `fixed`.  
   Multiple matches → use the **latest start date** (ties → first in list).
3. **p periods**: if transaction date falls in a p period, *add* `extra` to remanent.  
   Multiple matches → add **all** extras.
4. **k periods**: mark `inKPeriod: true/false` (used to filter which investments count).

### Also rejects:
- Negative amounts
- Duplicate transactions (same date + amount)

### Request
```json
{
  "q": [{"fixed": 0, "start": "2023-07-01 00:00:00", "end": "2023-07-31 23:59:59"}],
  "p": [{"extra": 30, "start": "2023-10-01 00:00:00", "end": "2023-12-31 23:59:59"}],
  "k": [{"start": "2023-01-01 00:00:00", "end": "2023-12-31 23:59:59"}],
  "wage": 50000,
  "transactions": [
    {"date": "2023-02-28 15:49:20", "amount": 375},
    {"date": "2023-07-15 10:30:00", "amount": 620},
    {"date": "2023-10-12 20:15:30", "amount": 250},
    {"date": "2023-10-12 20:15:30", "amount": 250},
    {"date": "2023-12-17 08:09:45", "amount": -480}
  ]
}
```

### Response
```json
{
  "valid": [
    {"date": "2023-02-28 15:49:20", "amount": 375.0, "ceiling": 400.0, "remanent": 25.0, "inKPeriod": true},
    {"date": "2023-07-15 10:30:00", "amount": 620.0, "ceiling": 700.0, "remanent": 0.0, "inKPeriod": true},
    {"date": "2023-10-12 20:15:30", "amount": 250.0, "ceiling": 300.0, "remanent": 80.0, "inKPeriod": true}
  ],
  "invalid": [
    {"date": "2023-10-12 20:15:30", "amount": 250.0, "message": "Duplicate transaction"},
    {"date": "2023-12-17 08:09:45", "amount": -480.0, "message": "Negative amounts are not allowed"}
  ]
}
```

> Note: The July transaction gets `remanent = 0` because it falls in the q period with `fixed: 0`.  
> The October transaction gets `remanent = 50 + 30 = 80` because it falls in the p period with `extra: 30`.

---

## Key Business Rules Summary

| Rule | Detail |
|------|--------|
| Ceiling | `ceil(amount / 100) * 100` |
| Base remanent | `ceiling − amount` |
| q override | Replaces remanent; latest-start-date wins on conflict |
| p addition | Adds extra; all matching p periods cumulate |
| k filter | Tags transactions; only k-period ones count toward final investment |
| Duplicates | Same date + amount = duplicate (second occurrence rejected) |
| Negatives | Always rejected |