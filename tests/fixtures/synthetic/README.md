# Synthetic test fixtures: NOT real data

Every file in this folder is **hand-written synthetic data** for automated tests only.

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

Lines end in CRLF like the source. `.gitattributes` keeps git from changing that.
