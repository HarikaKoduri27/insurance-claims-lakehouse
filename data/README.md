# data/

Everything in this folder except this README is git-ignored.

Source data is **downloaded, not committed**:

- It is licensed CC BY 4.0 by its authors (see `../DATA_LICENSE.md`).
- It contains date fields (birth date, driving-licence date) that are reviewed
  for privacy before any of it reaches Gold tables. See `docs/data_privacy_review.md` (step 3).

Expected layout after running the download script (step 2):

```
data/
├── raw/                     # files exactly as published, checked against SHA-256
│   ├── Motor vehicle insurance data.csv
│   ├── sample type claim.csv
│   └── Descriptive of the variables.xlsx
└── manifest.json            # source URL, DOI, download time, SHA-256, row counts
```
