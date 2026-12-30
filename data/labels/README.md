# Hand-labelled quality sample

`sample.txt` lists the sample reports: 15 CISA advisories, two per year 2020–2026 (plus one),
medium-sized. `label_sheet.csv` holds one row per fact that the LLM extracted from them
(prompt v2, recorded responses), together with the validator's verdict.

Build or refresh the sheet: `.venv/bin/python tools/make_label_sheet.py`
Evaluate it:                `.venv/bin/python tools/eval_quality.py`

## How to label

Open `label_sheet.csv` in Numbers/Excel and `context/<CODE>.md` next to it (the chunk text with the
fact ids under each chunk). Judge every fact **as the LLM produced it**, regardless of what the
validator decided, so that the validator itself can be evaluated.

**`label`**: `1` if all of the following hold, otherwise `0`:

1. The fact is stated in the chunk text (not only implied, not outside knowledge).
2. Subject and object are specific named entities (not "threat actors", "the malware", an author agency).
3. Both entity types are right (a malware is not labelled Tool, a CVE is a Vulnerability, ...).
4. The relation and its direction are right (the actor uses the tool, not the other way round).

**`norm_ok`**: only for rows with `validator = valid` AND `label = 1`: `1` if the `normalized` column
names the right entity (e.g. "Fancy Bear" became APT28, "energy sector" became Energy), `0` if
normalization merged it into a wrong entity or produced a wrong name. Leave it empty everywhere else.

**`note`**: optional, e.g. why a fact is wrong. Notes help when writing the report.

Borderline cases, decided once so the labels are consistent:
- Technique facts with an ATT&CK ID next to the sentence (`... [T1566.002]`) count as stated.
- A description instead of a name is wrong as subject or object: "Chinese MSS-affiliated cyber threat
  actors", "PRC state-sponsored actors", "ransomware affiliates". A named group (APT40, Volt Typhoon)
  or a named agency unit acting as the actor (GRU Unit 26165, FSB Center 16) counts as a name.
- "Unnamed actors used X to deploy malware M" -> `M -USES-> X` counts as correct (prompt rule 2).
- A sector named only as part of a list ("energy, water and healthcare sectors") counts as stated.
- A Windows API function or a command line as a Tool (`GetUserNameW`, `cmd.exe /c`) is wrong.
- A Sector the text names in other words counts as correct when it clearly maps to one sector
  ("government networks" -> Government Facilities), even if the validator rejected it; a target that is
  not a sector ("journalists", "small businesses", "critical infrastructure" in general) is wrong.
- A technique ID that is not an ATT&CK technique (`TA0010` is a tactic, not a technique) is wrong.

## Manual (blind) sample

`manual_sample.txt` lists 10 further reports (not in `sample.txt`) labelled by hand without any
pre-annotation: the blind sheet hides the LLM suggestion, the validator verdict and the normalized names.

```
.venv/bin/python tools/make_label_sheet.py --reports "$(paste -sd, data/labels/manual_sample.txt)" --sheet data/labels/manual_sheet.csv --blind
```

After labelling (`label` = 1/0), the verdicts are added back and both rule versions are evaluated:

```
.venv/bin/python tools/make_label_sheet.py --reports "$(paste -sd, data/labels/manual_sample.txt)" --sheet data/labels/manual_eval_r1.csv --keep-from data/labels/manual_sheet.csv --no-context
RULES_VERSION=r2 .venv/bin/python tools/make_label_sheet.py --reports "$(paste -sd, data/labels/manual_sample.txt)" --sheet data/labels/manual_eval_r2.csv --keep-from data/labels/manual_sheet.csv --no-context
.venv/bin/python tools/eval_quality.py --sheet data/labels/manual_eval_r1.csv --out experiments/results/quality_manual.json
.venv/bin/python tools/eval_quality.py --sheet data/labels/manual_eval_r2.csv --out experiments/results/quality_manual_r2.json
```

The LLM-assisted sample is evaluated with rules r2 the same way:

```
RULES_VERSION=r2 .venv/bin/python tools/make_label_sheet.py --sheet data/labels/label_sheet_r2.csv --keep-from data/labels/label_sheet.csv --no-context
.venv/bin/python tools/eval_quality.py --sheet data/labels/label_sheet_r2.csv --out experiments/results/quality_r2.json
```
