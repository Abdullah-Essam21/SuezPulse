# External reference datasets

These are the raw source files used by the enrichment layer. They are **not**
runtime output: `reference.py` reads them, validates them, and loads them into
the warehouse's Silver reference tables. The loader records the SHA-256 of every
file it reads in `reference_dataset_metadata`, so a changed file is picked up
automatically on the next `python reference.py --load`.

Do not edit the raw files by hand. If a source is refreshed, replace the file
and run the loader again; the hash check will reload the affected table.

| Dataset | Used for | Local file(s) | Rows loaded | License |
|---|---|---|---|---|
| Upply Global Seaport Open Data | `silver_ports` (primary) | `UPPLY-SEAPORTS.csv` | 14,269 | CC BY 4.0 |
| UN/LOCODE Code List | `silver_ports` (supplement) | `artifacts/release/csv/UNLOCODE CodeListPart1-3.csv` | 547 new codes | UNECE terms of use |
| Marine Regions EEZ + country union v4 (2024-10) | `silver_maritime_areas` | `EEZ_land_union_v4_202410/.../*.shp` + sidecars | 328 | CC BY 4.0 |

## Upply seaports

- Source: <https://opendata.upply.com/seaports>
- File: `UPPLY-SEAPORTS.csv` (semicolon-delimited, header row)
- Columns: `code`, `name`, `latitude`, `longitude`, `country_code`, `zone_code`
- License: **CC BY 4.0**
- Attribution: Upply (<https://www.upply.com>)
- SHA-256: `0a32871c050a243d34ebe794d41076910cdd131ab490db634d3c8fa96a7e90fb`
- Size: 615,755 bytes

The CSV is the loader input. `UPPLY-SEAPORTS.xlsx` is the original workbook and
is not read by the pipeline.

### Why a UN/LOCODE supplement?

Upply does not contain `SGSIN`, the most common destination in the current AIS
data, nor several other major ports. Phase 1 therefore adds a narrow UN/LOCODE
supplement for codes Upply does not carry. Upply always wins on a code
collision, so every row has exactly one `source` value (`upply` or `unlocode`).

## UN/LOCODE

- Source: <https://unece.org/trade/cefact/unlocode-code-list-country-and-territory>
- Files: `artifacts/release/csv/UNLOCODE CodeListPart1.csv`,
  `Part2.csv`, `Part3.csv`
- License: **UNECE UN/LOCODE terms of use** (retain the UNECE attribution)
- Attribution: United Nations Economic Commission for Europe (UNECE)
- Only rows whose `function` starts with `1` (port) and whose coordinates parse
  as `DDMMN DDDMME` are used.
- SHA-256:
  - `Part1.csv`: `a578f1caa76850f0d46ff7dab71bed53be84f8a0b0b3b6157e7de6d169ba37f2`
  - `Part2.csv`: `b63c997fd42acfffbc8b3d8dd4ad6d97182dd8a0f123f6fa29bad41219b68dcc`
  - `Part3.csv`: `65898aef20602d63b5394af4ebb2ddb1f0d0ad2ee0841c07040046b111a9371d`
- Total size: 7,300,133 bytes

## Marine Regions EEZ + country union v4

- Source: <https://www.marineregions.org/downloads.php>
- Product: *Union of the ESRI Country shapefile and the Exclusive Economic
  Zones*, version 4, released 2024-10
- Local path:
  `EEZ_land_union_v4_202410/EEZ_land_union_v4_202410/EEZ_land_union_v4_202410.shp`
- CRS: **EPSG:4326**
- License: **CC BY 4.0**
- Citation: Flanders Marine Institute (2024). *Union of the ESRI Country
  shapefile and the Exclusive Economic Zones (version 4).* Available online at
  <https://www.marineregions.org/>. <https://doi.org/10.14284/698>
- Terms of use: Marine Regions is intended for scientific, educational and
  research use. It has **no legal value** and must not be used for legal,
  economic-resource or navigational purposes. See
  `EEZ_land_union_v4_202410/EEZ_land_union_v4_202410/LICENSE_EEZ_LAND_v4.txt`.
- SHA-256:
  - `.shp`: `75aefbf949733235a2eda9d3b4d223c0898945005b8ed10f83d44ba3a58f6cdf`
  - `.dbf`: `13afc71275e244f62d390f3285f7f64adf318ede4058982f14c1f99c68ef2ee9`
  - `.shx`: `1da258f6e05658a42b875bf06f44bdf340d95344457bce3e62b6c8e675776756`
  - `.prj`: `a02a27b1d1982c8516d83398e85a3c8b1aef1713c13ef4d84d7bde17430c07c4`
  - `.cpg`: `3ad3031f5503a4404af825262ee8232cc04d4ea6683d42c5dd0a2f2a27ac9824`
- Total size: 26,658,628 bytes (the specification's "18.3 MB" refers to an
  older download; this v4-202410 archive is larger).

This product is a **union of country boundaries and EEZs**, not a legal
classification of territorial sea, contiguous zone, internal waters, EEZ or
high seas. The code and documentation therefore use the neutral term
`maritime_area`, never `eez_type`.

`MRGID_EEZ` is missing for 42 features (mostly landlocked countries), so
`silver_maritime_areas.source_area_id` falls back to `UNION:<name>` for those.
`ISO_TER1` is missing for 35 features; the value is preserved as NULL rather
than invented.
