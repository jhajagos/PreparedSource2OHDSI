"""Build a sample prepared source, as CSV files, for testing the note and note_nlp mapping.

The input is a set of HL7 C-CDA example documents (CC0), one directory per patient
(./test/samples/hl7_ccda_examples/). The script:

1. Runs the CDA mapper (cda_to_prepared_source_fragments.py) and the fragment combiner
   (clean_combine_prepared_source_fragments.py) on each patient directory, and concatenates the
   per-patient tables into one CSV per prepared source table.
2. Writes source_note.csv: one note per C-CDA section that has narrative text. The note text is the
   section's <text> block flattened to plain text (paragraphs, list items and table rows on their own
   lines, table cells separated by " | "). The note class is the section's LOINC code.
3. Writes source_note_nlp.csv: SNOMED CT annotations of that text, from two sources:
   - "ref": a coded SNOMED entry whose originalText/reference points at an element of the narrative.
     The span is exactly that element's text, as the document's author linked it.
   - "dict": a dictionary match of SNOMED clinical finding, disorder and procedure names and
     synonyms, from an OMOP vocabulary export (concept.parquet and concept_synonym.parquet).
     The longest match wins; matches that overlap a "ref" span are dropped.
   - "hpo": a second NLP system, a dictionary match of active HPO (Human Phenotype Ontology) clinical
     finding, disorder and morphologic abnormality names and synonyms. HPO concepts are non-standard
     in OMOP, so these test mapping a source concept to its standard concept through "Maps to". It
     can annotate the same text as the SNOMED annotations. s_note_nlp_code holds the identifier as HPO
     tools write it (HP:0002018) and m_note_nlp_code the OMOP concept_code (HP_0002018), as a code
     changed at ingestion.
   Each annotation gets a simple context: term_exists is "N" when a negation cue ("no", "denies",
   "negative for", ...) comes shortly before the term on the same line; term_temporal is "past" in
   history sections or after "history of", otherwise "present"; and term_modifiers notes
   "experiencer=family" in the family history section.

The s_id of an annotation starts with "ref:", "dict:" or "hpo:", and s_nlp_system names the source.
s_offset is the 0-based character offset of the term in s_note_text, and
s_note_text[offset:offset + len(s_lexical_variant)] == s_lexical_variant.

Needs pyspark (to read the vocabulary) and pypdf (imported by the CDA mapper). Example:

    python build_note_nlp_samples.py --vocabulary-path /data/ohdsi/vocabulary/export/ \\
        --output-directory ../csv/samples/hl7_ccda_note_nlp/
"""

import argparse
import csv
import glob
import os
import pathlib
import re
import shutil
import sys
import tempfile
import xml.etree.ElementTree as ET

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import cda_to_prepared_source_fragments as cda  # noqa: E402
import clean_combine_prepared_source_fragments as combine  # noqa: E402
import preparedsource2ohdsi.prepared_source as ps  # noqa: E402

HL7 = "{urn:hl7-org:v3}"
SNOMED_OID = "2.16.840.1.113883.6.96"
HPO_OID = "obo.hpo"  # map/ohdsi/mappings/oid_to_vocabulary_id.json

# s_nlp_system for each annotation source
NLP_SYSTEMS = {
    "ref": "C-CDA originalText reference",
    "dict": "build_note_nlp_samples.py SNOMED dictionary match",
    "hpo": "build_note_nlp_samples.py HPO dictionary match",
}

# Which concepts each dictionary matches against
DICTIONARY_FILTERS = {
    # active, standard SNOMED findings, disorders and procedures
    "SNOMED": {"standard": True, "classes": ["Clinical Finding", "Disorder", "Procedure"]},
    # HPO concepts are all non-standard in OMOP (most map to SNOMED); skip qualifiers and observables
    "HPO": {"standard": False, "classes": ["Clinical Finding", "Disorder", "Morph Abnormality"]},
}
LOINC_OID = "2.16.840.1.113883.6.1"

BLOCK_TAGS = {"paragraph", "item", "tr", "caption", "list", "table", "thead", "tbody", "tfoot", "br", "renderMultiMedia"}
CELL_TAGS = {"td", "th"}

# Sections (LOINC) whose findings are in the past, and the family history section
PAST_SECTIONS = {"11348-0", "47519-4"}  # History of past illness, History of procedures
FAMILY_SECTION = "10157-6"

NEGATION_CUES = ["no", "not", "denies", "denied", "negative for", "without", "free of", "ruled out",
                 "absence of", "never had", "no evidence of", "no history of", "no signs of"]
PAST_CUES = ["history of", "h/o", "status post", "s/p", "past"]
# A cue applies only within its sentence, and not past one of these words
SCOPE_TERMINATORS = {"but", "however", "although", "except", "positive", "pos"}
CUE_WINDOW_TOKENS = 6

TOKEN_RE = re.compile(r"[A-Za-z0-9]+(?:['/\-][A-Za-z0-9]+)*")
SEMANTIC_TAG_RE = re.compile(r"\s*\((disorder|finding|procedure|situation|morphologic abnormality|regime/therapy)\)\s*$")
MAX_NGRAM = 8
MIN_TERM_CHARS = 4

# SNOMED names that match ordinary words in these documents but carry no clinical meaning there
STOP_TERMS = {
    "normal", "abnormal", "active", "inactive", "resolved", "stable", "unstable", "improved", "worse",
    "plan", "problem", "history", "follow up", "follow-up", "none", "date", "status", "positive",
    "negative", "unknown", "patient", "present", "absent", "pending", "complete", "completed",
    "discharge", "admission", "good", "fair", "poor", "mild", "moderate", "severe", "chronic", "acute",
    "left", "right", "high", "low", "well", "alert", "able", "unable", "ill", "sick", "treatment",
    "therapy", "procedure", "finding", "disorder", "result", "results", "test", "review", "exam",
    "examination", "assessment", "evaluation", "consultation", "referral", "education", "counseling",
    "monitoring", "observation", "surgery", "operation", "intervention", "care", "visit", "contact",
    "report", "note", "signed", "smoker", "never", "former", "current", "daily", "weekly", "once",
    "twice", "continue", "continued", "stop", "stopped", "start", "started", "tablet", "capsule",
    "oral", "injection", "dose", "drug", "medication", "medications", "allergy", "allergies",
    "reaction", "food", "general", "family", "social", "single", "married", "employed", "retired",
    "white", "black", "male", "female", "adult", "child", "infant", "pregnant", "alive", "deceased",
    "died", "death", "dead", "fall", "falls", "walking", "living", "home", "alone", "independent",
    "communication", "diet", "related", "presence", "measurement", "imaging", "prescription",
    "placement", "inspection", "palpation", "illness", "religious", "distress", "drinks",
    "mental status", "functional assessment", "prognosis",
}


def ext(tag):
    return HL7 + tag


def local_name(tag):
    return tag.split("}", 1)[1] if "}" in tag else tag


class NarrativeText:
    """Flatten a section <text> element to plain text, recording the span of every element with an ID."""

    def __init__(self):
        self.parts = []
        self.length = 0
        self.at_line_start = True
        self.pending_space = False
        self.id_spans = {}

    def _write(self, s):
        self.parts.append(s)
        self.length += len(s)

    def text(self, s):
        if not s:
            return
        collapsed = re.sub(r"\s+", " ", s)
        if collapsed.startswith(" "):
            self.pending_space = True
            collapsed = collapsed[1:]
        trailing = collapsed.endswith(" ")
        collapsed = collapsed.rstrip(" ")
        if collapsed:
            if self.pending_space and not self.at_line_start:
                self._write(" ")
            self._write(collapsed)
            self.at_line_start = False
            self.pending_space = False
        if trailing:
            self.pending_space = True

    def separator(self, s):
        if not self.at_line_start:
            self._write(s)
            self.pending_space = False

    def newline(self):
        if not self.at_line_start:
            self._write("\n")
            self.at_line_start = True
            self.pending_space = False

    def walk(self, element):
        name = local_name(element.tag)
        if name in BLOCK_TAGS:
            self.newline()
        if name in CELL_TAGS:
            self.separator(" | ")
        start = self.length
        self.text(element.text)
        for child in element:
            self.walk(child)
            self.text(child.tail)
        if element.get("ID"):
            self.id_spans[element.get("ID")] = (start, self.length)
        if name in BLOCK_TAGS:
            self.newline()

    def value(self):
        return "".join(self.parts).rstrip("\n")


def flatten_section_text(text_element):
    flattener = NarrativeText()
    flattener.text(text_element.text)
    for child in text_element:
        flattener.walk(child)
        flattener.text(child.tail)
    note_text = flattener.value()
    spans = {}
    for element_id, (start, end) in flattener.id_spans.items():
        start, end = max(0, start), min(end, len(note_text))
        # Trim the separators and whitespace a block element can begin or end with
        while start < end and note_text[start] in " |\n":
            start += 1
        while end > start and note_text[end - 1] in " |\n":
            end -= 1
        if end > start:
            spans[element_id] = (start, end)
    return note_text, spans


def tokens(text):
    return [(m.start(), m.end(), m.group(0).lower()) for m in TOKEN_RE.finditer(text)]


def normalize_term(term):
    return " ".join(t for _, _, t in tokens(SEMANTIC_TAG_RE.sub("", term)))


def candidate_ngrams(texts):
    keys = set()
    for text in texts:
        toks = tokens(text)
        for i in range(len(toks)):
            for n in range(1, MAX_NGRAM + 1):
                if i + n > len(toks):
                    break
                keys.add(" ".join(t for _, _, t in toks[i:i + n]))
    return keys


def load_dictionaries(vocabulary_path, candidate_keys):
    """{vocabulary_id: {normalized term: (concept_code, concept_name)}} for the DICTIONARY_FILTERS
    vocabularies, restricted to terms that occur in the notes."""
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    from pyspark.sql.types import StringType

    spark = SparkSession.builder.master("local[*]").appName("BuildNoteNLPSamples").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    all_concepts = spark.read.parquet(os.path.join(vocabulary_path, "concept.parquet"))
    synonym = spark.read.parquet(os.path.join(vocabulary_path, "concept_synonym.parquet")).filter(
        F.col("language_concept_id") == 4180186)  # English
    keys = spark.createDataFrame([(k,) for k in candidate_keys], ["key"])
    normalize_udf = F.udf(normalize_term, StringType())

    dictionaries = {}
    for vocabulary_id, spec in DICTIONARY_FILTERS.items():
        concept = all_concepts.filter((F.col("vocabulary_id") == vocabulary_id) & F.col("invalid_reason").isNull() &
                                      F.col("concept_class_id").isin(*spec["classes"]))
        if spec["standard"]:
            concept = concept.filter(F.col("standard_concept") == "S")
        dictionaries[vocabulary_id] = match_terms(concept, synonym, keys, normalize_udf)
    spark.stop()
    return dictionaries


def match_terms(concept, synonym, keys, normalize_udf):
    from pyspark.sql import functions as F

    names = concept.select("concept_id", "concept_code", "concept_name",
                           F.col("concept_name").alias("term"), F.lit(0).alias("is_synonym"))
    synonyms = concept.join(synonym, "concept_id").select(
        "concept_id", "concept_code", "concept_name", F.col("concept_synonym_name").alias("term"),
        F.lit(1).alias("is_synonym"))

    terms = names.unionByName(synonyms).withColumn("key", normalize_udf("term"))
    matched = terms.join(F.broadcast(keys), "key").select(
        "key", "concept_id", "concept_code", "concept_name", "is_synonym").distinct().collect()

    # One concept per term: prefer a preferred name over a synonym, then the lowest concept_id
    best = {}
    for row in matched:
        rank = (row["is_synonym"], row["concept_id"])
        if row["key"] not in best or rank < best[row["key"]][0]:
            best[row["key"]] = (rank, row["concept_code"], row["concept_name"])
    return {key: (code, name) for key, (_, code, name) in best.items()}


def usable_term(key):
    if len(key) < MIN_TERM_CHARS or key in STOP_TERMS:
        return False
    if not re.search(r"[a-z]", key) or key[0].isdigit():
        return False
    return True


def preceding_sentence_tokens(text, start, n):
    """The last n tokens before start in the same sentence, cut at a scope terminator."""
    sentence_start = max(text.rfind(c, 0, start) for c in ".;:\n") + 1
    preceding = [t for _, _, t in tokens(text[sentence_start:start])]
    for i in range(len(preceding) - 1, -1, -1):
        if preceding[i] in SCOPE_TERMINATORS:
            preceding = preceding[i + 1:]
            break
    return preceding[-n:]


def shares_word(lexical_variant, display):
    """True if the two strings share a word (compared on its first 5 letters), ignoring short words."""
    def stems(s):
        return {t[:5] for _, _, t in tokens(s) if len(t) > 3}
    return bool(stems(lexical_variant) & stems(display))


def has_cue(preceding, cues):
    joined = " " + " ".join(preceding) + " "
    return any(f" {cue} " in joined or joined.rstrip().endswith(" " + cue) for cue in cues)


def context(text, start, section_code):
    preceding = preceding_sentence_tokens(text, start, CUE_WINDOW_TOKENS)
    term_exists = "N" if has_cue(preceding, NEGATION_CUES) else "Y"
    past = section_code in PAST_SECTIONS or has_cue(preceding, PAST_CUES)
    term_temporal = "past" if past else "present"
    term_modifiers = "experiencer=family" if section_code == FAMILY_SECTION else None
    return term_exists, term_temporal, term_modifiers


def snippet(text, start, end, width=60):
    s = max(0, start - width)
    e = min(len(text), end + width)
    return text[s:e].replace("\n", " ")[:250]


def iter_sections(root):
    for section in root.iter(ext("section")):
        text_element = section.find(ext("text"))
        if text_element is None:
            continue
        code = section.find(ext("code"))
        yield section, text_element, code


def snomed_references(section, spans):
    """[(start, end, code, display)] for SNOMED codes in the section's entries that reference its narrative."""
    found = []
    for element in section.iter():
        if local_name(element.tag) not in ("code", "value", "translation"):
            continue
        if element.get("codeSystem") != SNOMED_OID or not element.get("code"):
            continue
        reference = element.find(f"{ext('originalText')}/{ext('reference')}")
        if reference is None:
            continue
        target = reference.get("value", "").lstrip("#")
        if target in spans:
            start, end = spans[target]
            found.append((start, end, element.get("code"), element.get("displayName")))
    return found


def build_notes(patient_directories, known_encounters):
    """Notes and (unannotated) note sections for every document under the patient directories.

    A note is linked to its document's encompassingEncounter only if the CDA mapper wrote that encounter
    for the same person (known_encounters: {(s_person_id, s_encounter_id)}).
    """
    notes = []
    sections = []
    note_obj = ps.SourceNoteObject()
    for directory in patient_directories:
        s_person_id = cda.generate_patient_identifier(directory, salt=SALT)
        for xml_file in sorted(glob.glob(os.path.join(directory, "*.xml"))):
            root = ET.parse(xml_file).getroot()
            source_system = f"c-cda/{cda.clean_file_name(xml_file)}"
            effective_time = root.find(ext("effectiveTime"))
            note_datetime = cda.clean_datetime(effective_time.get("value")) if effective_time is not None and effective_time.get("value") else None
            encounter_id = None
            encompassing = root.find(f"{ext('componentOf')}/{ext('encompassingEncounter')}")
            if encompassing is not None:
                id_tuple = cda._encounter_id_tuple(encompassing)
                if id_tuple:
                    encounter_id = cda.generate_encounter_identifier(s_person_id, id_tuple)
            if (s_person_id, encounter_id) not in known_encounters:
                encounter_id = None
            for index, (section, text_element, code) in enumerate(iter_sections(root)):
                note_text, spans = flatten_section_text(text_element)
                if not note_text.strip():
                    continue
                section_code = code.get("code") if code is not None else None
                title = (section.findtext(ext("title")) or "").strip() or (code.get("displayName") if code is not None else None)
                note = note_obj.dict_template()
                note.update({
                    "s_id": f"{source_system}#section{index}",
                    "s_person_id": s_person_id,
                    "s_encounter_id": encounter_id,
                    "s_note_datetime": note_datetime,
                    "s_note_text": note_text,
                    "s_note_title": title,
                    "s_note_class": title,
                    "s_note_class_code": section_code,
                    "s_note_class_code_type": "LOINC" if section_code else None,
                    "s_note_class_code_type_oid": LOINC_OID if section_code else None,
                    # The OHDSI mapper reads the note class from the m_ fields, as the CDA mapper sets them
                    "m_note_class_code": section_code,
                    "m_note_class_code_type_oid": LOINC_OID if section_code else None,
                    "s_note_type": "EHR",
                    "s_note_type_code": "OMOP4976890",
                    "s_note_type_code_type": "Type",
                    "s_note_type_code_type_oid": "ohdsi.type_concept",
                    "s_language": "English",
                    "s_encoding": "UTF-8",
                    "s_source_system": source_system,
                })
                notes.append(note)
                sections.append((note, section, spans))
    return notes, sections


def dictionary_matches(text, dictionary, taken):
    """Longest-match dictionary lookup over the tokens of text: [(start, end, code, name)].
    Spans in taken (a list, updated in place) are skipped."""
    found = []
    toks = tokens(text)
    i = 0
    while i < len(toks):
        match = None
        for n in range(min(MAX_NGRAM, len(toks) - i), 0, -1):
            key = " ".join(t for _, _, t in toks[i:i + n])
            if usable_term(key) and key in dictionary:
                match = (n, key)
                break
        if match:
            n, key = match
            start, end = toks[i][0], toks[i + n - 1][1]
            if not any(start < e and s < end for s, e in taken):
                taken.append((start, end))
                code, name = dictionary[key]
                found.append((start, end, code, name))
            i += n
        else:
            i += 1
    return found


def code_fields(source, code, name):
    """The s_ and m_ code fields of an annotation.

    HPO tools write identifiers as HP:0002018, while OMOP's concept_code is HP_0002018. The sample
    keeps the tool's form in s_note_nlp_code and puts the form changed at ingestion in m_note_nlp_code,
    which the mapper prefers."""
    if source == "hpo":
        return {
            "s_note_nlp": name, "s_note_nlp_code": code.replace("_", ":", 1),
            "s_note_nlp_code_type": "HPO", "s_note_nlp_code_type_oid": HPO_OID,
            "m_note_nlp": name, "m_note_nlp_code": code,
            "m_note_nlp_code_type": "HPO", "m_note_nlp_code_type_oid": HPO_OID,
        }
    return {
        "s_note_nlp": name, "s_note_nlp_code": code,
        "s_note_nlp_code_type": "SNOMED", "s_note_nlp_code_type_oid": SNOMED_OID,
    }


def annotate(sections, dictionaries, nlp_datetime):
    nlp_obj = ps.SourceNoteNLPObject()
    rows = []
    for note, section, spans in sections:
        text = note["s_note_text"]
        section_code = note["s_note_class_code"]
        annotations = []
        taken = []

        for start, end, code, display in snomed_references(section, spans):
            # A reference can point at text the code doesn't name, such as an allergy's type code
            # ("Propensity to adverse reactions to drug") pointing at its reaction ("hives").
            # Keep it only if the code's display name and the text share a word.
            if display and not shares_word(text[start:end], display):
                continue
            if any(start < e and s < end for s, e in taken):
                continue
            taken.append((start, end))
            annotations.append(("ref", start, end, code, display))

        for start, end, code, name in dictionary_matches(text, dictionaries["SNOMED"], taken):
            annotations.append(("dict", start, end, code, name))

        # HPO is a separate NLP system: it can annotate the same text as the SNOMED annotations
        for start, end, code, name in dictionary_matches(text, dictionaries["HPO"], []):
            annotations.append(("hpo", start, end, code, name))

        for source, start, end, code, name in sorted(annotations, key=lambda a: (a[1], a[0])):
            term_exists, term_temporal, term_modifiers = context(text, start, section_code)
            row = nlp_obj.dict_template()
            row.update({
                "s_id": f"{source}:{note['s_id']}:{start}:{code}",
                "s_note_id": note["s_id"],
                "s_section": note["s_note_title"],
                "s_section_code": section_code,
                "s_section_code_type": "LOINC" if section_code else None,
                "s_section_code_type_oid": LOINC_OID if section_code else None,
                "s_snippet": snippet(text, start, end),
                "s_offset": str(start),
                "s_lexical_variant": text[start:end],
                **code_fields(source, code, name),
                "s_term_exists": term_exists,
                "s_term_temporal": term_temporal,
                "s_term_modifiers": term_modifiers,
                "s_nlp_system": NLP_SYSTEMS[source],
                "s_nlp_datetime": nlp_datetime,
            })
            rows.append(row)
    return rows


def write_csv(path, rows, header):
    with open(path, "w", newline="", encoding="utf-8") as fw:
        writer = csv.DictWriter(fw, fieldnames=header, extrasaction="raise")
        writer.writeheader()
        for row in rows:
            writer.writerow(row)


def concatenate_tables(combined_directories, output_directory):
    """Concatenate each per-patient ps/<table>.csv into one output/<table>.csv, with a union header."""
    tables = sorted({os.path.basename(p) for d in combined_directories for p in glob.glob(os.path.join(d, "*.csv"))})
    counts = {}
    for table in tables:
        if table in ("source_note.csv", "source_note_nlp.csv"):
            continue
        rows, header = [], []
        for d in combined_directories:
            path = os.path.join(d, table)
            if not os.path.exists(path):
                continue
            with open(path, newline="", encoding="utf-8") as f:
                reader = csv.DictReader(f)
                header += [h for h in reader.fieldnames if h not in header]
                rows += list(reader)
        write_csv(os.path.join(output_directory, table), rows, header)
        counts[table] = len(rows)
    return counts


SALT = "hl7 c-cda examples"


def main(samples_directory, vocabulary_path, output_directory, nlp_datetime):
    samples_directory = os.path.abspath(samples_directory)
    output_directory = os.path.abspath(output_directory)
    os.makedirs(output_directory, exist_ok=True)

    patients = sorted(d for d in os.listdir(samples_directory) if os.path.isdir(os.path.join(samples_directory, d)))
    original_directory = os.getcwd()

    with tempfile.TemporaryDirectory() as work:
        # Run the CDA mapper on a copy so its output/ folders stay out of the samples directory. The person
        # id hashes only the patient folder's name, so it does not depend on where the copy is.
        for patient in patients:
            shutil.copytree(os.path.join(samples_directory, patient), os.path.join(work, patient),
                            ignore=shutil.ignore_patterns("output"))
        os.chdir(work)
        try:
            combined = []
            for patient in patients:
                relative = patient + "/"
                cda.main(relative, SALT)
                combine.main([relative], output_directory=os.path.join("combined", patient))
                combined.append(os.path.join(work, "combined", patient, "output", "ps"))

            counts = concatenate_tables(combined, output_directory)

            with open(os.path.join(output_directory, "source_encounter.csv"), newline="", encoding="utf-8") as f:
                known_encounters = {(r["s_person_id"], r["s_encounter_id"]) for r in csv.DictReader(f)}
            notes, sections = build_notes([p + "/" for p in patients], known_encounters)
        finally:
            os.chdir(original_directory)

    dictionaries = load_dictionaries(vocabulary_path, candidate_ngrams(n["s_note_text"] for n in notes))
    nlp_rows = annotate(sections, dictionaries, nlp_datetime)

    write_csv(os.path.join(output_directory, "source_note.csv"), notes, ps.SourceNoteObject().fields())
    write_csv(os.path.join(output_directory, "source_note_nlp.csv"), nlp_rows, ps.SourceNoteNLPObject().fields())
    counts["source_note.csv"] = len(notes)
    counts["source_note_nlp.csv"] = len(nlp_rows)

    for table in sorted(counts):
        print(f"{counts[table]:6d}  {table}")
    by_source = {}
    for row in nlp_rows:
        key = (row["s_id"].split(":", 1)[0], row["s_term_exists"])
        by_source[key] = by_source.get(key, 0) + 1
    print("note_nlp by source and term_exists:", dict(sorted(by_source.items())))


if __name__ == "__main__":
    here = pathlib.Path(__file__).parent
    parser = argparse.ArgumentParser(description="Build sample prepared source CSV files, with notes annotated "
                                                 "with SNOMED CT and HPO terms, from the HL7 C-CDA example documents.")
    parser.add_argument("-s", "--samples-directory", default=str(here / "test" / "samples" / "hl7_ccda_examples"),
                        help="Directory with one subdirectory of C-CDA XML files per patient")
    parser.add_argument("-v", "--vocabulary-path", required=True,
                        help="Directory holding the OMOP vocabulary export: concept.parquet and concept_synonym.parquet")
    parser.add_argument("-o", "--output-directory", default=str(here.parent / "csv" / "samples" / "hl7_ccda_note_nlp"),
                        help="Directory to write the prepared source CSV files to")
    parser.add_argument("--nlp-datetime", default="2026-12-11 00:00:00",
                        help="Value for s_nlp_datetime; fixed so that the output is the same on every run")
    args = parser.parse_args()
    main(args.samples_directory, args.vocabulary_path, args.output_directory, args.nlp_datetime)
