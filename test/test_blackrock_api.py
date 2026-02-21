"""
Unit tests for BlackRock Retirement Savings API
Run with: pytest test_blackrock_api.py -v
"""

import pytest
from fastapi.testclient import TestClient
from blackrock_api import app

client = TestClient(app)


# ═══════════════════════════════════════════════════════════════
#  ENDPOINT 1 — /transactions:parse
# ═══════════════════════════════════════════════════════════════

class TestTransactionParser:

    def test_basic_rounding(self):
        """Standard amounts round up to next multiple of 100."""
        res = client.post("/blackrock/challengeN/transactions:parse", json={
            "transactions": [
                {"date": "2023-10-12 20:15:30", "amount": 250},
                {"date": "2023-02-28 15:49:20", "amount": 375},
                {"date": "2023-07-01 21:59:00", "amount": 620},
                {"date": "2023-12-17 08:09:45", "amount": 480},
            ]
        })
        assert res.status_code == 200
        txns = res.json()["transactions"]
        assert txns[0] == {"date": "2023-10-12 20:15:30", "amount": 250.0, "ceiling": 300.0, "remanent": 50.0}
        assert txns[1] == {"date": "2023-02-28 15:49:20", "amount": 375.0, "ceiling": 400.0, "remanent": 25.0}
        assert txns[2] == {"date": "2023-07-01 21:59:00", "amount": 620.0, "ceiling": 700.0, "remanent": 80.0}
        assert txns[3] == {"date": "2023-12-17 08:09:45", "amount": 480.0, "ceiling": 500.0, "remanent": 20.0}

    def test_exact_multiple_of_100(self):
        """Amounts that are already multiples of 100 → ceiling equals amount, remanent is 0."""
        res = client.post("/blackrock/challengeN/transactions:parse", json={
            "transactions": [{"date": "2023-01-01 00:00:00", "amount": 200}]
        })
        t = res.json()["transactions"][0]
        assert t["ceiling"] == 200.0
        assert t["remanent"] == 0.0

    def test_amount_just_above_multiple(self):
        """Amount 101 → ceiling 200, remanent 99."""
        res = client.post("/blackrock/challengeN/transactions:parse", json={
            "transactions": [{"date": "2023-05-10 10:00:00", "amount": 101}]
        })
        t = res.json()["transactions"][0]
        assert t["ceiling"] == 200.0
        assert t["remanent"] == 99.0

    def test_amount_just_below_multiple(self):
        """Amount 99 → ceiling 100, remanent 1."""
        res = client.post("/blackrock/challengeN/transactions:parse", json={
            "transactions": [{"date": "2023-05-10 10:00:00", "amount": 99}]
        })
        t = res.json()["transactions"][0]
        assert t["ceiling"] == 100.0
        assert t["remanent"] == 1.0

    def test_single_transaction(self):
        """Single transaction returns single-item list."""
        res = client.post("/blackrock/challengeN/transactions:parse", json={
            "transactions": [{"date": "2023-06-15 12:00:00", "amount": 151}]
        })
        txns = res.json()["transactions"]
        assert len(txns) == 1
        assert txns[0]["ceiling"] == 200.0
        assert txns[0]["remanent"] == 49.0

    def test_empty_transactions(self):
        """Empty list returns empty list."""
        res = client.post("/blackrock/challengeN/transactions:parse", json={"transactions": []})
        assert res.status_code == 200
        assert res.json()["transactions"] == []

    def test_large_amount(self):
        """Large amount is rounded correctly."""
        res = client.post("/blackrock/challengeN/transactions:parse", json={
            "transactions": [{"date": "2023-03-01 09:00:00", "amount": 4999999999}]
        })
        t = res.json()["transactions"][0]
        assert t["ceiling"] == 5000000000.0
        assert t["remanent"] == 1.0

    def test_decimal_amount(self):
        """Decimal amount rounds up to next multiple of 100."""
        res = client.post("/blackrock/challengeN/transactions:parse", json={
            "transactions": [{"date": "2023-08-20 14:30:00", "amount": 250.75}]
        })
        t = res.json()["transactions"][0]
        assert t["ceiling"] == 300.0
        assert abs(t["remanent"] - 49.25) < 0.01

    def test_order_preserved(self):
        """Output transactions are in the same order as input."""
        transactions = [
            {"date": "2023-12-01 10:00:00", "amount": 550},
            {"date": "2023-01-01 10:00:00", "amount": 150},
            {"date": "2023-06-15 10:00:00", "amount": 350},
        ]
        res = client.post("/blackrock/challengeN/transactions:parse", json={"transactions": transactions})
        txns = res.json()["transactions"]
        assert txns[0]["amount"] == 550.0
        assert txns[1]["amount"] == 150.0
        assert txns[2]["amount"] == 350.0


# ═══════════════════════════════════════════════════════════════
#  ENDPOINT 2 — /transactions:validator
# ═══════════════════════════════════════════════════════════════

class TestTransactionValidator:

    BASE_TRANSACTIONS = [
        {"date": "2023-01-15 10:30:00", "amount": 2000, "ceiling": 2000, "remanent": 0},
        {"date": "2023-03-20 14:45:00", "amount": 3500, "ceiling": 3600, "remanent": 100},
        {"date": "2023-06-10 09:15:00", "amount": 1500, "ceiling": 1500, "remanent": 0},
    ]

    def test_all_valid_transactions(self):
        """All valid transactions appear in valid list, none in invalid."""
        res = client.post("/blackrock/challengeN/transactions:validator", json={
            "wage": 50000,
            "transactions": self.BASE_TRANSACTIONS
        })
        data = res.json()
        assert len(data["valid"]) == 3
        assert len(data["invalid"]) == 0

    def test_negative_amount_rejected(self):
        """Transaction with negative amount is moved to invalid with correct message."""
        res = client.post("/blackrock/challengeN/transactions:validator", json={
            "wage": 50000,
            "transactions": [
                {"date": "2023-07-10 09:15:00", "amount": -250, "ceiling": 200, "remanent": 30}
            ]
        })
        data = res.json()
        assert len(data["valid"]) == 0
        assert len(data["invalid"]) == 1
        assert data["invalid"][0]["message"] == "Negative amounts are not allowed"

    def test_mixed_valid_and_invalid(self):
        """Mix of valid and invalid transactions are correctly separated."""
        res = client.post("/blackrock/challengeN/transactions:validator", json={
            "wage": 50000,
            "transactions": [
                {"date": "2023-01-15 10:30:00", "amount": 2000, "ceiling": 2000, "remanent": 0},
                {"date": "2023-03-20 14:45:00", "amount": 3500, "ceiling": 3600, "remanent": 100},
                {"date": "2023-06-10 09:15:00", "amount": 1500, "ceiling": 1500, "remanent": 0},
                {"date": "2023-07-10 09:15:00", "amount": -250, "ceiling": 200, "remanent": 30},
            ]
        })
        data = res.json()
        assert len(data["valid"]) == 3
        assert len(data["invalid"]) == 1

    def test_duplicate_transactions_rejected(self):
        """Duplicate transactions (same date + amount) → second copy goes to invalid."""
        res = client.post("/blackrock/challengeN/transactions:validator", json={
            "wage": 50000,
            "transactions": [
                {"date": "2023-05-01 10:00:00", "amount": 500, "ceiling": 500, "remanent": 0},
                {"date": "2023-05-01 10:00:00", "amount": 500, "ceiling": 500, "remanent": 0},
            ]
        })
        data = res.json()
        assert len(data["valid"]) == 1
        assert len(data["invalid"]) == 1
        assert "Duplicate" in data["invalid"][0]["message"]

    def test_same_amount_different_dates_not_duplicate(self):
        """Same amount on different dates are NOT duplicates."""
        res = client.post("/blackrock/challengeN/transactions:validator", json={
            "wage": 50000,
            "transactions": [
                {"date": "2023-05-01 10:00:00", "amount": 500, "ceiling": 500, "remanent": 0},
                {"date": "2023-06-01 10:00:00", "amount": 500, "ceiling": 500, "remanent": 0},
            ]
        })
        data = res.json()
        assert len(data["valid"]) == 2
        assert len(data["invalid"]) == 0

    def test_same_date_different_amounts_not_duplicate(self):
        """Same date but different amounts are NOT duplicates."""
        res = client.post("/blackrock/challengeN/transactions:validator", json={
            "wage": 50000,
            "transactions": [
                {"date": "2023-05-01 10:00:00", "amount": 300, "ceiling": 300, "remanent": 0},
                {"date": "2023-05-01 10:00:00", "amount": 500, "ceiling": 500, "remanent": 0},
            ]
        })
        data = res.json()
        assert len(data["valid"]) == 2
        assert len(data["invalid"]) == 0

    def test_incorrect_ceiling_rejected(self):
        """Transaction with wrong ceiling value is invalid."""
        res = client.post("/blackrock/challengeN/transactions:validator", json={
            "wage": 50000,
            "transactions": [
                {"date": "2023-05-01 10:00:00", "amount": 350, "ceiling": 500, "remanent": 150}
            ]
        })
        data = res.json()
        assert len(data["invalid"]) == 1
        assert "ceiling" in data["invalid"][0]["message"].lower()

    def test_incorrect_remanent_rejected(self):
        """Transaction with wrong remanent value is invalid."""
        res = client.post("/blackrock/challengeN/transactions:validator", json={
            "wage": 50000,
            "transactions": [
                {"date": "2023-05-01 10:00:00", "amount": 350, "ceiling": 400, "remanent": 99}
            ]
        })
        data = res.json()
        assert len(data["invalid"]) == 1
        assert "remanent" in data["invalid"][0]["message"].lower()

    def test_remanent_exceeds_wage(self):
        """Transaction where remanent > wage is invalid."""
        res = client.post("/blackrock/challengeN/transactions:validator", json={
            "wage": 10,
            "transactions": [
                {"date": "2023-05-01 10:00:00", "amount": 350, "ceiling": 400, "remanent": 50}
            ]
        })
        data = res.json()
        assert len(data["invalid"]) == 1

    def test_zero_amount_valid(self):
        """Amount of 0 with ceiling 100 and remanent 100 is valid."""
        res = client.post("/blackrock/challengeN/transactions:validator", json={
            "wage": 50000,
            "transactions": [
                {"date": "2023-01-01 00:00:00", "amount": 0, "ceiling": 100, "remanent": 100}
            ]
        })
        data = res.json()
        assert len(data["valid"]) == 1

    def test_empty_transactions(self):
        """Empty list returns empty valid and invalid lists."""
        res = client.post("/blackrock/challengeN/transactions:validator", json={
            "wage": 50000,
            "transactions": []
        })
        data = res.json()
        assert data["valid"] == []
        assert data["invalid"] == []


# ═══════════════════════════════════════════════════════════════
#  ENDPOINT 3 — /transactions:filter
# ═══════════════════════════════════════════════════════════════

class TestTemporalConstraintsFilter:

    def test_example_from_spec(self):
        """Reproduces the exact example from the challenge specification."""
        res = client.post("/blackrock/challengeN/transactions:filter", json={
            "q": [{"fixed": 0, "start": "2023-07-01 00:00:00", "end": "2023-07-31 23:59:59"}],
            "p": [{"extra": 30, "start": "2023-10-01 00:00:00", "end": "2023-12-31 23:59:59"}],
            "k": [{"start": "2023-01-01 00:00:00", "end": "2023-12-31 23:59:59"}],
            "wage": 50000,
            "transactions": [
                {"date": "2023-02-28 15:49:20", "amount": 375},
                {"date": "2023-07-15 10:30:00", "amount": 620},
                {"date": "2023-10-12 20:15:30", "amount": 250},
                {"date": "2023-10-12 20:15:30", "amount": 250},   # duplicate
                {"date": "2023-12-17 08:09:45", "amount": -480},  # negative
            ]
        })
        data = res.json()
        valid = data["valid"]
        invalid = data["invalid"]

        # Feb: no periods → base remanent = 400 - 375 = 25; in k = true
        feb = next(t for t in valid if "02-28" in t["date"])
        assert feb["remanent"] == 25.0
        assert feb["inKPeriod"] is True

        # Jul: falls in q(fixed=0) → remanent = 0; in k = true
        jul = next(t for t in valid if "07-15" in t["date"])
        assert jul["remanent"] == 0.0
        assert jul["inKPeriod"] is True

        # Oct: falls in p(extra=30) → remanent = (300-250) + 30 = 80; in k = true
        oct_t = next(t for t in valid if "10-12" in t["date"])
        assert oct_t["remanent"] == 80.0
        assert oct_t["inKPeriod"] is True

        # Duplicate Oct + negative Dec in invalid
        assert len(invalid) == 2
        messages = [i["message"] for i in invalid]
        assert any("Duplicate" in m for m in messages)
        assert any("Negative" in m for m in messages)

    def test_no_period_rules(self):
        """Without q/p/k, remanent is just the base ceiling - amount."""
        res = client.post("/blackrock/challengeN/transactions:filter", json={
            "q": [], "p": [], "k": [],
            "wage": 50000,
            "transactions": [{"date": "2023-05-10 10:00:00", "amount": 450}]
        })
        t = res.json()["valid"][0]
        assert t["ceiling"] == 500.0
        assert t["remanent"] == 50.0
        assert t["inKPeriod"] is False

    def test_q_period_replaces_remanent(self):
        """A q period replaces the remanent with fixed amount."""
        res = client.post("/blackrock/challengeN/transactions:filter", json={
            "q": [{"fixed": 15, "start": "2023-05-01 00:00:00", "end": "2023-05-31 23:59:59"}],
            "p": [], "k": [],
            "wage": 50000,
            "transactions": [{"date": "2023-05-10 10:00:00", "amount": 450}]
        })
        t = res.json()["valid"][0]
        assert t["remanent"] == 15.0   # replaced, not 50

    def test_q_period_boundary_inclusive(self):
        """q period start/end dates are inclusive."""
        res = client.post("/blackrock/challengeN/transactions:filter", json={
            "q": [{"fixed": 5, "start": "2023-05-01 00:00:00", "end": "2023-05-31 23:59:59"}],
            "p": [], "k": [],
            "wage": 50000,
            "transactions": [
                {"date": "2023-05-01 00:00:00", "amount": 450},   # on start boundary
                {"date": "2023-05-31 23:59:59", "amount": 450},   # on end boundary
                {"date": "2023-04-30 23:59:59", "amount": 450},   # just before
                {"date": "2023-06-01 00:00:00", "amount": 450},   # just after
            ]
        })
        valid = res.json()["valid"]
        on_start = next(t for t in valid if "05-01" in t["date"])
        on_end   = next(t for t in valid if "05-31" in t["date"])
        before   = next(t for t in valid if "04-30" in t["date"])
        after    = next(t for t in valid if "06-01" in t["date"])
        assert on_start["remanent"] == 5.0
        assert on_end["remanent"]   == 5.0
        assert before["remanent"]   == 50.0   # not in period
        assert after["remanent"]    == 50.0   # not in period

    def test_multiple_q_periods_latest_start_wins(self):
        """When multiple q periods match, the one with the latest start date wins."""
        res = client.post("/blackrock/challengeN/transactions:filter", json={
            "q": [
                {"fixed": 10, "start": "2023-05-01 00:00:00", "end": "2023-05-31 23:59:59"},
                {"fixed": 99, "start": "2023-05-15 00:00:00", "end": "2023-05-31 23:59:59"},
            ],
            "p": [], "k": [],
            "wage": 50000,
            "transactions": [{"date": "2023-05-20 12:00:00", "amount": 450}]
        })
        # Latest start is May 15 → fixed = 99
        t = res.json()["valid"][0]
        assert t["remanent"] == 99.0

    def test_multiple_q_same_start_first_in_list_wins(self):
        """When q periods have same start date, use the first one in the list."""
        res = client.post("/blackrock/challengeN/transactions:filter", json={
            "q": [
                {"fixed": 42, "start": "2023-05-01 00:00:00", "end": "2023-05-31 23:59:59"},
                {"fixed": 77, "start": "2023-05-01 00:00:00", "end": "2023-05-31 23:59:59"},
            ],
            "p": [], "k": [],
            "wage": 50000,
            "transactions": [{"date": "2023-05-10 12:00:00", "amount": 450}]
        })
        t = res.json()["valid"][0]
        assert t["remanent"] == 42.0   # first in list

    def test_p_period_adds_extra(self):
        """A p period adds its extra to the remanent."""
        res = client.post("/blackrock/challengeN/transactions:filter", json={
            "q": [],
            "p": [{"extra": 30, "start": "2023-10-01 00:00:00", "end": "2023-12-31 23:59:59"}],
            "k": [],
            "wage": 50000,
            "transactions": [{"date": "2023-10-12 20:15:30", "amount": 250}]
        })
        t = res.json()["valid"][0]
        # base remanent = 50, extra = 30 → 80
        assert t["remanent"] == 80.0

    def test_multiple_p_periods_all_added(self):
        """All matching p periods are accumulated."""
        res = client.post("/blackrock/challengeN/transactions:filter", json={
            "q": [],
            "p": [
                {"extra": 10, "start": "2023-10-01 00:00:00", "end": "2023-12-31 23:59:59"},
                {"extra": 20, "start": "2023-10-01 00:00:00", "end": "2023-12-31 23:59:59"},
            ],
            "k": [],
            "wage": 50000,
            "transactions": [{"date": "2023-11-01 10:00:00", "amount": 250}]
        })
        t = res.json()["valid"][0]
        # base = 50, p1 = 10, p2 = 20 → 80
        assert t["remanent"] == 80.0

    def test_q_then_p_applied_in_order(self):
        """q replaces remanent first, then p adds extra on top."""
        res = client.post("/blackrock/challengeN/transactions:filter", json={
            "q": [{"fixed": 5, "start": "2023-05-01 00:00:00", "end": "2023-05-31 23:59:59"}],
            "p": [{"extra": 20, "start": "2023-05-01 00:00:00", "end": "2023-05-31 23:59:59"}],
            "k": [],
            "wage": 50000,
            "transactions": [{"date": "2023-05-10 10:00:00", "amount": 450}]
        })
        t = res.json()["valid"][0]
        # q sets remanent = 5, then p adds 20 → 25
        assert t["remanent"] == 25.0

    def test_k_period_tagging(self):
        """Transactions inside k period are tagged inKPeriod=true, others false."""
        res = client.post("/blackrock/challengeN/transactions:filter", json={
            "q": [], "p": [],
            "k": [{"start": "2023-06-01 00:00:00", "end": "2023-08-31 23:59:59"}],
            "wage": 50000,
            "transactions": [
                {"date": "2023-07-15 10:00:00", "amount": 300},   # inside
                {"date": "2023-01-01 10:00:00", "amount": 300},   # outside
            ]
        })
        valid = res.json()["valid"]
        inside  = next(t for t in valid if "07-15" in t["date"])
        outside = next(t for t in valid if "01-01" in t["date"])
        assert inside["inKPeriod"]  is True
        assert outside["inKPeriod"] is False

    def test_k_period_boundary_inclusive(self):
        """k period boundaries are inclusive."""
        res = client.post("/blackrock/challengeN/transactions:filter", json={
            "q": [], "p": [],
            "k": [{"start": "2023-06-01 00:00:00", "end": "2023-06-30 23:59:59"}],
            "wage": 50000,
            "transactions": [
                {"date": "2023-06-01 00:00:00", "amount": 300},
                {"date": "2023-06-30 23:59:59", "amount": 400},
            ]
        })
        valid = res.json()["valid"]
        assert all(t["inKPeriod"] is True for t in valid)

    def test_multiple_k_periods(self):
        """A transaction in any k period is tagged true."""
        res = client.post("/blackrock/challengeN/transactions:filter", json={
            "q": [], "p": [],
            "k": [
                {"start": "2023-01-01 00:00:00", "end": "2023-03-31 23:59:59"},
                {"start": "2023-07-01 00:00:00", "end": "2023-09-30 23:59:59"},
            ],
            "wage": 50000,
            "transactions": [
                {"date": "2023-02-15 10:00:00", "amount": 300},   # in k1
                {"date": "2023-08-15 10:00:00", "amount": 300},   # in k2
                {"date": "2023-05-15 10:00:00", "amount": 300},   # in neither
            ]
        })
        valid = res.json()["valid"]
        assert valid[0]["inKPeriod"] is True
        assert valid[1]["inKPeriod"] is True
        assert valid[2]["inKPeriod"] is False

    def test_duplicate_transactions_in_filter(self):
        """Duplicate transactions (same date + amount) go to invalid."""
        res = client.post("/blackrock/challengeN/transactions:filter", json={
            "q": [], "p": [], "k": [],
            "wage": 50000,
            "transactions": [
                {"date": "2023-10-12 20:15:30", "amount": 250},
                {"date": "2023-10-12 20:15:30", "amount": 250},
            ]
        })
        data = res.json()
        assert len(data["valid"]) == 1
        assert len(data["invalid"]) == 1
        assert "Duplicate" in data["invalid"][0]["message"]

    def test_negative_amount_in_filter(self):
        """Negative amounts are rejected even before period rules apply."""
        res = client.post("/blackrock/challengeN/transactions:filter", json={
            "q": [], "p": [], "k": [],
            "wage": 50000,
            "transactions": [{"date": "2023-12-17 08:09:45", "amount": -480}]
        })
        data = res.json()
        assert len(data["valid"]) == 0
        assert len(data["invalid"]) == 1
        assert "Negative" in data["invalid"][0]["message"]

    def test_empty_transactions_filter(self):
        """Empty input returns empty valid and invalid."""
        res = client.post("/blackrock/challengeN/transactions:filter", json={
            "q": [], "p": [], "k": [],
            "wage": 50000,
            "transactions": []
        })
        data = res.json()
        assert data["valid"] == []
        assert data["invalid"] == []

    def test_q_fixed_zero_sets_remanent_to_zero(self):
        """q period with fixed=0 sets the remanent to zero."""
        res = client.post("/blackrock/challengeN/transactions:filter", json={
            "q": [{"fixed": 0, "start": "2023-07-01 00:00:00", "end": "2023-07-31 23:59:59"}],
            "p": [], "k": [],
            "wage": 50000,
            "transactions": [{"date": "2023-07-15 10:00:00", "amount": 620}]
        })
        t = res.json()["valid"][0]
        assert t["remanent"] == 0.0

    def test_p_period_boundary_inclusive(self):
        """p period start/end dates are inclusive."""
        res = client.post("/blackrock/challengeN/transactions:filter", json={
            "q": [],
            "p": [{"extra": 50, "start": "2023-10-01 00:00:00", "end": "2023-10-31 23:59:59"}],
            "k": [],
            "wage": 50000,
            "transactions": [
                {"date": "2023-10-01 00:00:00", "amount": 250},   # on start
                {"date": "2023-10-31 23:59:59", "amount": 250},   # on end
                {"date": "2023-09-30 23:59:59", "amount": 250},   # before
                {"date": "2023-11-01 00:00:00", "amount": 250},   # after
            ]
        })
        valid = res.json()["valid"]
        on_start = next(t for t in valid if t["date"] == "2023-10-01 00:00:00")
        on_end   = next(t for t in valid if t["date"] == "2023-10-31 23:59:59")
        before   = next(t for t in valid if t["date"] == "2023-09-30 23:59:59")
        after    = next(t for t in valid if t["date"] == "2023-11-01 00:00:00")
        assert on_start["remanent"] == 100.0   # 50 base + 50 extra
        assert on_end["remanent"]   == 100.0
        assert before["remanent"]   == 50.0    # only base
        assert after["remanent"]    == 50.0    # only base

    def test_overlapping_q_and_p_with_k(self):
        """Complex scenario: overlapping q and p periods with k tagging."""
        res = client.post("/blackrock/challengeN/transactions:filter", json={
            "q": [{"fixed": 10, "start": "2023-03-01 00:00:00", "end": "2023-09-30 23:59:59"}],
            "p": [
                {"extra": 5,  "start": "2023-01-01 00:00:00", "end": "2023-06-30 23:59:59"},
                {"extra": 15, "start": "2023-06-01 00:00:00", "end": "2023-12-31 23:59:59"},
            ],
            "k": [{"start": "2023-04-01 00:00:00", "end": "2023-12-31 23:59:59"}],
            "wage": 50000,
            "transactions": [
                # Jan: only p1 → base 50 + 5 = 55; not in k
                {"date": "2023-01-15 10:00:00", "amount": 250},
                # Apr: q(10) + p1(5) → 10+5=15; in k
                {"date": "2023-04-15 10:00:00", "amount": 250},
                # Jul: q(10) + p2(15) → 10+15=25; in k
                {"date": "2023-07-15 10:00:00", "amount": 250},
                # Nov: only p2 → base 50 + 15 = 65; in k
                {"date": "2023-11-15 10:00:00", "amount": 250},
            ]
        })
        valid = res.json()["valid"]
        jan = next(t for t in valid if "01-15" in t["date"])
        apr = next(t for t in valid if "04-15" in t["date"])
        jul = next(t for t in valid if "07-15" in t["date"])
        nov = next(t for t in valid if "11-15" in t["date"])

        assert jan["remanent"] == 55.0
        assert jan["inKPeriod"] is False
        assert apr["remanent"] == 15.0
        assert apr["inKPeriod"] is True
        assert jul["remanent"] == 25.0
        assert jul["inKPeriod"] is True
        assert nov["remanent"] == 65.0
        assert nov["inKPeriod"] is True