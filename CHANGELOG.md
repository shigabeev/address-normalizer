# Changelog

## 2.0.1 — 2026-12-03

- Keep unmarked compound house numbers such as `13/2`, `13а`, and `13а/2`
  whole before corpus, structure, or apartment markers.
- Preserve source spans and prevent parts of these house numbers from leaking
  into the street name or unparsed text.

## 2.0.0 — 2026-07-29

- Added a dependency-free typed parser for Russian address strings.
- Added conservative address-span detection for free-form messages.
- Preserved source offsets, unparsed content, warnings, and alternatives.
- Added JSON/JSONL CLI support and a compact bundled sequence model.
- Published separate benchmark domains and a detailed 500-row failure table.
- Added Russian and English documentation.
- Licensed the project under GPL-3.0-only.
