# HL7 C-CDA example documents

Twelve complete C-CDA documents from the HL7 C-CDA Examples repository, https://github.com/HL7/C-CDA-Examples
(commit `ad5007a`, 2025-03-13). They are published under CC0 1.0 (public domain); the license is in
[LICENSE](LICENSE). The patients and all clinical content are fictional HL7 test data.

The documents are grouped into one directory per patient, because the CDA mapper treats a directory as
one person:

| Directory | File | From `Documents/` in the HL7 repository |
|---|---|---|
| `isabella_jones` | `CCD_1.xml` | `CCD/CCD 1/CCD.XML` |
| | `CCD_2.xml` | `CCD/CCD 2/CCD.xml` |
| | `Discharge_Summary.xml` | `Discharge Summary/` |
| | `History_and_Physical.xml` | `History and Physical/` |
| | `Operative_Note.xml` | `Operative Note/` |
| | `Procedure_Note.xml` | `Procedure Note/` |
| `eve_betterhalf` | `Care_Plan.xml` | `Care Plan/` |
| | `Consultation_Note.xml` | `Consultation Note/` |
| | `Referral_Note.xml` | `Referral Note/` |
| | `Transfer_Summary.xml` | `Transfer Summary/` |
| `adam_everyman` | `Diagnostic_Imaging_Report.xml` | `Diagnostic Imaging Report/` |
| | `Progress_Note.xml` | `Progress Note/` |

The files are unchanged apart from their names. HL7 reuses some identifiers across these examples: for
example, encounter `2a620155-9d11-439e-92b3-5d9815ff4de8` appears in documents for two different patients.

`../../../build_note_nlp_samples.py` turns these documents into the sample prepared source in
`map/prepared_source/csv/samples/hl7_ccda_note_nlp/`.
