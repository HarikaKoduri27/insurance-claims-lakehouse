"""Generate the SYNTHETIC ML test fixtures (deterministic; not real data).

    python tests/fixtures/synthetic/make_ml_fixture.py

Writes two files next to this script:
  policy_periods_ml_synthetic.csv                 base fixture
  policy_periods_ml_future_changed_synthetic.csv  identical, except
      * every period starting on or after 2017-07-01 has different claims, cost and
        policies in force (future outcomes), and
      * the end-of-data snapshot columns (N_claims_history, R_Claims_history, Seniority,
        Max_policies, Max_products, Payment, Value_vehicle) differ on every row.
The pair drives the end-to-end leakage test: nothing about a period that starts before
2017-07-01 (features, training data, fitted models, predictions) may change.

IDs 9601+ cannot collide with real contract ids in tests. Claim counts and costs come
from a seeded random generator; they exist only to exercise code paths.
"""

from __future__ import annotations

import random
from datetime import date
from pathlib import Path

HERE = Path(__file__).resolve().parent
HEADER = (
    "ID;Date_start_contract;Date_last_renewal;Date_next_renewal;Date_birth;Date_driving_licence;"
    "Distribution_channel;Seniority;Policies_in_force;Max_policies;Max_products;Lapse;Date_lapse;"
    "Payment;Premium;Cost_claims_year;N_claims_year;N_claims_history;R_Claims_history;Type_risk;"
    "Area;Second_driver;Year_matriculation;Power;Cylinder_capacity;Value_vehicle;N_doors;Type_fuel;"
    "Length;Weight"
)
FIRST_ID = 9601
CONTRACTS = 240
CHANGE_FROM = date(2017, 7, 1)
LAST_RENEWAL = date(2018, 12, 1)


def _d(x: date) -> str:
    return x.strftime("%d/%m/%Y")


def _add_years(x: date, n: int) -> date:
    return x.replace(year=x.year + n)


def _month(i: int) -> date:
    """Nov 2015 + i months."""
    y, m = divmod(10 + i, 12)
    return date(2015 + y, m + 1, 1)


def rows(changed: bool) -> list[str]:
    rng = random.Random(9601)
    out = []
    for k in range(CONTRACTS):
        cid = FIRST_ID + k
        start = _month(k % 26)
        birth = date(1950 + rng.randrange(48), 1 + rng.randrange(12), 1 + rng.randrange(28))
        licence = _add_years(birth, 18 + rng.randrange(12))
        channel, area, second = rng.randrange(2), rng.randrange(2), rng.randrange(2)
        risk = rng.choice([2, 3, 3, 3, 4])
        reg_year = 2000 + rng.randrange(16)
        power = 60 + rng.randrange(140)
        fuel = rng.choice("PD")
        payment, seniority = rng.randrange(2), 1 + rng.randrange(8)
        value = 8000 + rng.randrange(20000)
        base_rate = 0.15 + 0.15 * (risk == 4) + 0.1 * area + 0.2 * (birth.year > 1990)
        history = 0
        period, policies = start, 1 + rng.randrange(2)
        while period <= LAST_RENEWAL:
            n = sum(rng.random() < base_rate / 2 for _ in range(2))
            cost = round(sum(rng.gammavariate(2.0, 300.0) for _ in range(n)), 2)
            pol = policies + rng.randrange(2)
            if changed and period >= CHANGE_FROM:
                n, cost, pol = n + 2, round(cost + 5000.0, 2), pol + 3
            history += n
            snap = (
                (history + 7, 0.9, seniority + 5, 6, 3, 1 - payment, value + 999)
                if changed
                else (
                    history,
                    round(history / max(1, k % 5 + 1), 2),
                    seniority,
                    4,
                    1,
                    payment,
                    value,
                )
            )
            premium = round(250 + 40 * risk + 60 * area + rng.randrange(100) + 0.5, 2)
            out.append(
                ";".join(
                    str(v)
                    for v in (
                        cid,
                        _d(start),
                        _d(period),
                        _d(_add_years(period, 1)),
                        _d(birth),
                        _d(licence),
                        channel,
                        snap[2],
                        pol,
                        snap[3],
                        snap[4],
                        0,
                        "",
                        snap[5],
                        f"{premium:.2f}",
                        f"{cost:.2f}" if cost else "0",
                        n,
                        snap[0],
                        snap[1],
                        risk,
                        area,
                        second,
                        reg_year,
                        power,
                        900 + 10 * power,
                        snap[6],
                        5,
                        fuel,
                        "4.2",
                        900 + 5 * power,
                    )
                )
            )
            period = _add_years(period, 1)
    return out


def main() -> None:
    for name, changed in (
        ("policy_periods_ml_synthetic.csv", False),
        ("policy_periods_ml_future_changed_synthetic.csv", True),
    ):
        text = "\r\n".join([HEADER, *rows(changed)]) + "\r\n"
        (HERE / name).write_bytes(text.encode("utf-8"))


if __name__ == "__main__":
    main()
