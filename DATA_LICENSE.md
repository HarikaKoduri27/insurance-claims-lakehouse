# Data license and citation

This repository's **code** (source, SQL, configuration and documentation) is
MIT licensed (see `LICENSE`). The MIT license does **not** cover the source
dataset: it is not part of this repository and is licensed separately.

## Source dataset

| Field | Value |
|---|---|
| Title | Dataset of an actual motor vehicle insurance portfolio |
| Authors | Josep Lledó; Jose M. Pavía |
| Publisher | Mendeley Data |
| Version | 2 (published 2024-07-30) |
| DOI | [10.17632/5cxyb5fp4f.2](https://doi.org/10.17632/5cxyb5fp4f.2) |
| License | [Creative Commons Attribution 4.0 International (CC BY 4.0)](https://creativecommons.org/licenses/by/4.0/) |
| Coverage | Non-life motor insurance portfolio, Spain, November 2015 – December 2018 |
| Variable definitions | Variables file in the dataset; monetary definitions from Segura-Gisbert, Lledó & Pavía (2025), *European Actuarial Journal* 15:241–253, [doi:10.1007/s13385-024-00398-0](https://doi.org/10.1007/s13385-024-00398-0) |
| Size (as published) | 105,555 rows × 30 columns (to be verified on download, see `data/manifest.json`) |

### Citation

> Lledó, J., & Pavía, J. M. (2024). *Dataset of an actual motor vehicle
> insurance portfolio* (Version 2) [Data set]. Mendeley Data.
> https://doi.org/10.17632/5cxyb5fp4f.2

## How this project uses the data

- **Not redistributed.** Raw files are downloaded by `scripts/download_data.py`
  (added in step 2) into `data/raw/`, which is git-ignored. Each file is
  verified against the SHA-256 hash published by Mendeley Data.
- **Changes made.** As CC BY 4.0 requires, changes are indicated: this project
  replays the records in time order, standardizes column names and types in
  the Silver layer, quarantines records that fail validation, derives
  aggregates, age/experience bands and model predictions, and masks personal
  date fields. Bronze keeps the source columns and values as delivered.
  Every transformation is documented in `docs/`.
- **No endorsement.** The dataset authors and publisher have not reviewed,
  endorsed or been involved with this project or its results.
- **Not generalizable.** Results describe one Spanish motor portfolio from
  2015–2018 and should not be read as representative of other insurers,
  countries, products or time periods.

## Synthetic test fixtures

Files under `tests/fixtures/synthetic/` are small, hand-written synthetic
records used only to test behaviours the source data cannot demonstrate
(for example CDC deletes or out-of-order updates). They are not derived from
the source dataset, are never loaded into pipeline tables, and are labelled
`record_origin = 'synthetic_fixture'`.
