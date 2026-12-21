# Sample prepared source with notes and SNOMED CT and HPO annotations

A small prepared source, as CSV files, for testing the mapping of `source_note` to `note` and of
`source_note_nlp` to `note_nlp`. It is built from twelve HL7 C-CDA example documents for three fictional
patients (see `map/prepared_source/cda/test/samples/hl7_ccda_examples/`, CC0).

| File | Rows | Content |
|---|---|---|
| `source_person.csv` | 3 | Isabella Jones, Eve Betterhalf, Adam Everyman |
| `source_note.csv` | 171 | One note per document section with narrative text |
| `source_note_nlp.csv` | 553 | SNOMED CT terms (369 rows, 125 distinct codes, in 133 notes) and HPO terms (184 rows, 57 distinct codes, in 73 notes) found in the notes |
| `source_condition.csv`, `source_procedure.csv`, `source_medication.csv`, `source_result.csv`, `source_encounter.csv`, ... | | The structured entries, from the CDA mapper |

The CSV files use the prepared source field names, so they can be staged with
`map/prepared_source/csv/stage_streamlined_prepared_source.py` (set `prepared_source_csv_table_path` to
this directory, and exclude the tables that are not here: `source_device`, `source_encounter_map`,
`source_person_map`, `source_payer`, `source_encounter_detail` and `source_relationship`).

## Notes

Each note is the narrative `<text>` of one C-CDA section, flattened to plain text: paragraphs, list items
and table rows on their own lines, table cells separated by `" | "`. The note class is the section's
LOINC code (`m_note_class_code`), the title is the section title, the date is the document's
`effectiveTime`, and the type is EHR. When mapped to OHDSI, 166 of the 171 notes get a LOINC note class
concept; the other 5 have section codes that are not in the vocabulary.

No note is linked to an encounter. Notes would link to their document's `encompassingEncounter`, but the
CDA mapper does not write encounters from `encompassingEncounter`, and the two encounters it does write
come from documents without one.

Those two encounters, Eve's and Isabella's, carry the same id in their documents
(`2a620155-9d11-439e-92b3-5d9815ff4de8`, no extension). `s_encounter_id` hashes the person with that id,
so they stay two visits for two people; the document's id is in `s_id`.

The example documents do not agree on demographics. Isabella's folder includes `CCD_1.xml`, which
describes Eve (born 1975), and Eve's `Transfer_Summary.xml` gives 1945 as her birth year. The combiner
takes each `source_person` value from the first document, in file name order, that has one, so
Isabella's row comes from `CCD_1.xml`.

Patients' documents repeat some entries. The combiner writes a fact that several documents share once, so
`source_condition`, `source_medication`, `source_procedure` and `source_result` hold each distinct entry
once (see "Mapping to Prepared Source" in `map/prepared_source/cda/README.md`).
Gender, race and ethnicity keep the documents' codes (HL7 AdministrativeGender, CDC Race and Ethnicity)
in the `s_` fields, and the `m_` fields hold the OMOP codes the mapper uses: `M`/`F`, race `5` (White)
and `Not Hispanic`. See "Mapping to Prepared Source" in `map/prepared_source/cda/README.md`.

## Annotations

Annotations are silver-standard: produced by rules, not reviewed by a person. Use them to test that the
mapping carries every field through, not to measure NLP accuracy.

- **`ref:`** (8 rows): a coded SNOMED entry in the document whose `originalText/reference` points at a
  part of the section's narrative. The span is the text the document's author linked to the code. A
  reference is kept only if the code's display name and the text share a word, which drops references
  such as an allergy's type code pointing at its reaction.
- **`dict:`** (361 rows): a dictionary match of the names and English synonyms of active, standard
  SNOMED CT clinical findings, disorders and procedures (Athena vocabulary v5.0 29-AUG-26). The longest
  match wins; ordinary words that are also SNOMED names ("normal", "plan", "diet", ...) are skipped.
- **`hpo:`** (184 rows): a second NLP system, a dictionary match of the names and English synonyms of
  active HPO (Human Phenotype Ontology) clinical findings, disorders and morphologic abnormalities, with
  the same rules. It runs independently, so it can annotate the same text as a `dict:` row (144 spans
  have both). HPO concepts are non-standard in OMOP and map to standard SNOMED concepts through
  "Maps to", so these rows test mapping through a source concept.
  `s_note_nlp_code` holds the identifier as HPO tools write it (`HP:0002018`), which is not an OMOP
  `concept_code`; `m_note_nlp_code` holds the code changed at ingestion to the OMOP form (`HP_0002018`),
  which the mapper uses. Both have the code type `HPO` and the OID `obo.hpo`.

`s_nlp_system` names the source: `C-CDA originalText reference` for `ref:` rows,
`build_note_nlp_samples.py SNOMED dictionary match` for `dict:` rows and
`build_note_nlp_samples.py HPO dictionary match` for `hpo:` rows.

`s_offset` is the 0-based character offset of the term in `s_note_text`, so
`s_note_text[s_offset:s_offset + len(s_lexical_variant)] == s_lexical_variant`. `s_snippet` is up to 60
characters either side.

Context, by simple rules:

- `s_term_exists` is `N` (30 SNOMED and 21 HPO rows) when a negation cue ("no", "denies", "without", "negative for", ...)
  comes within six words before the term in the same sentence, and no word such as "but" or "positive"
  comes between. Lists are not handled: in "No distension, tenderness, or guarding, obese", "obese" is
  marked `N`.
- `s_term_temporal` is `past` (23 SNOMED and 13 HPO rows) in the history of past illness and history of procedures sections,
  or after "history of", "h/o", "s/p" or "status post"; otherwise `present`.
- `s_term_modifiers` is `experiencer=family` (5 SNOMED and 5 HPO rows) in the family history section.

## Mapping to OHDSI

`map/prepared_source/csv/stage_streamlined_prepared_source.py` stages these files (with `source_device`,
`source_encounter_map`, `source_person_map`, `source_payer`, `source_encounter_detail` and
`source_relationship` in `prepared_source_tables_to_exclude`), and `map/ohdsi/map_prepared_source_to_ohdsi_cdm.py`
maps them. With the Athena vocabulary v5.0 29-AUG-26 the result is 171 `note` rows and 553 `note_nlp` rows.
Every annotation gets a `note_nlp_concept_id`, and all but those in one section get a `section_concept_id`
(that section's LOINC code is not in the vocabulary). Each HPO row gets its HPO concept as
`note_nlp_source_concept_id` and a standard SNOMED concept as `note_nlp_concept_id`. Where both
dictionaries annotate the same text, they agree on the standard concept in 140 of 144 cases; for example
"Hives" is Urticaria through HPO and Wheal through SNOMED.

An annotation is linked to its note by `s_note_id` = the note's `s_id`. `source_note_nlp` is optional: if the
CSV file or the staged parquet file is missing, an empty table is used and `note_nlp` is written empty.

## Regenerating

The files are generated by `map/prepared_source/cda/build_note_nlp_samples.py`, which needs `pyspark`,
`pypdf` and an OMOP vocabulary export (`concept.parquet` and `concept_synonym.parquet`, as written by
`map/ohdsi/build_concept_tables_for_mapping.py`). The output is the same on every run with the same
vocabulary. From the repository root:

```bash
export PYTHONPATH=src
cd map/prepared_source/cda
python build_note_nlp_samples.py --vocabulary-path /data/ohdsi/vocabulary/export/
```

`map/prepared_source/cda/test/test_note_nlp_samples.py` checks that the files match the prepared source
objects and are consistent with each other.
