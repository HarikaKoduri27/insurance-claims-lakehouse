# Synthetic test fixtures: NOT real data

Every file in this folder is **synthetic data** for automated tests only: hand-written,
except the two ML files, which `make_ml_fixture.py` generates deterministically.

- No row is taken or derived from the source dataset. IDs start at 9001 so they cannot
  be confused with real contract ids.
- They use the real column headers so the code paths under test are the real ones.
- The landing code refuses to land files from a `fixtures` folder as
  `record_origin = 'source'`, and refuses synthetic origin for anything outside it. So
  these rows can never enter production pipeline tables.

| File | Purpose |
|---|---|
| `policy_periods_synthetic.csv` | Year-boundary renewals (31 Dec / 1 Jan), both quarantine reasons and a row with both, the structural motorbike gap, a row placed out of file order, one exact duplicate |
| `policy_periods_malformed_synthetic.csv` | One valid row, one unreadable renewal date, one row with 29 fields (reject paths) |
| `claim_type_sample_synthetic.csv` | Three claim-type rows including one exact duplicate |
| `policy_periods_silver_synthetic.csv` | Silver rules (IDs 9301+): a 3-period contract with claims for lagged features and SCD2, a lapse inside the period, a lapse at renewal, a period crossing the 2018-12-31 cut-off, a lapse date before the period start (with a premium and claim cost, to prove both are kept when exposure is 0), a 59-day continuity gap, NA / structural motorbike values with two unparseable values, an unparseable ID, one exact duplicate |
| `policy_periods_gold_synthetic.csv` | Gold suppression and metrics (IDs 9401–9480, one period each): 25 passenger cars in March 2016 (4 lapse during the period), 11 motorbikes, 9 vans with older drivers, exactly 10 passenger cars in April 2016, 12 lapsed at renewal and 3 lapsed before the period (June 2016), 10 immature periods (February 2018). Group sizes are chosen to hit each suppression rule: 9 (below 10), 11 (complementary), exactly 10 (published) |
| `claim_type_sample_gold_synthetic.csv` | Claim-type sample for the Gold sample mart: 12, 4 and 11 contracts per type, plus one exact duplicate row |
| `policy_periods_ml_synthetic.csv` | ML pipeline (IDs 9601–9840, 632 periods): 240 contracts starting each month Nov 2015 – Dec 2017 with yearly renewals up to Dec 2018, so the train, test and immature 2018 windows all hold multi-period contracts. **Generated**, not hand-written, by `make_ml_fixture.py` from a seeded random generator (claims and costs are fake) |
| `policy_periods_ml_future_changed_synthetic.csv` | Same as above except (a) every period starting on or after 2017-07-01 has different claims, cost and policies in force and (b) the snapshot columns (`N_claims_history`, `R_Claims_history`, `Seniority`, `Max_policies`, `Max_products`, `Payment`, `Value_vehicle`) differ on every row. Drives the end-to-end leakage test |

Lines end in CRLF like the source. `.gitattributes` keeps git from changing that.
