"""Reading C-CDA documents from a read-only location, one folder per patient.

cda_to_prepared_source_fragments.py writes everything (fragments, extracted PDF notes, the manifest)
under -o, the person id hashes only the patient folder's name, and -r converts one patient per
subfolder. clean_combine_prepared_source_fragments.py -r stacks the patients into one set of tables.
"""
import base64
import csv
import io
import os
import pathlib
import shutil
import stat
import tempfile
import unittest

from ..cda_to_prepared_source_fragments import generate_patient_identifier, main, main_root
from ..clean_combine_prepared_source_fragments import main_root as combine_main_root
from ..clean_combine_prepared_source_fragments import stack_patient_tables

current_directory = pathlib.Path(os.path.abspath(os.path.split(__file__)[0]))
CCDA_SAMPLE = current_directory / "samples" / "patient_1" / "Transition_of_Care_Referral_Summary.xml"


def _pdf_bytes():
    import pypdf
    writer = pypdf.PdfWriter()
    writer.add_blank_page(width=72, height=72)
    buffer = io.BytesIO()
    writer.write(buffer)
    return buffer.getvalue()


def _pdf_note_document():
    """A C-CDA with one note whose text is an embedded base64 PDF."""
    b64 = base64.standard_b64encode(_pdf_bytes()).decode("ascii")
    return f"""<ClinicalDocument xmlns="urn:hl7-org:v3">
  <recordTarget><patientRole><id root="2.16.840.1.113883.19.5" extension="1"/></patientRole></recordTarget>
  <component><structuredBody><component><section>
    <entry><act classCode="ACT" moodCode="EVN">
      <code code="34109-9" codeSystem="2.16.840.1.113883.6.1"/>
      <effectiveTime value="20200101"/>
      <text representation="B64" mediaType="application/pdf">{b64}</text>
    </act></entry>
  </section></component></structuredBody></component>
</ClinicalDocument>"""


def _read_csv(path):
    with open(path, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def _listing(directory):
    return sorted(str(p.relative_to(directory)) for p in pathlib.Path(directory).rglob("*"))


class TestPatientIdentifier(unittest.TestCase):

    def test_same_folder_reached_by_different_paths(self):
        expected = generate_patient_identifier("/gdrive/phr/jgh", salt="spectacular")
        for path in ["/data/input/jgh", "/data/input/jgh/", "jgh", "./jgh/", "/data/input/other/../jgh"]:
            self.assertEqual(expected, generate_patient_identifier(path, salt="spectacular"), path)

    def test_folder_name_and_salt_change_the_identifier(self):
        pid = generate_patient_identifier("/data/input/jgh", salt="spectacular")
        self.assertNotEqual(pid, generate_patient_identifier("/data/input/abc", salt="spectacular"))
        self.assertNotEqual(pid, generate_patient_identifier("/data/input/jgh", salt="another dataset"))


class TestReadOnlyInput(unittest.TestCase):

    def setUp(self):
        self.tmp_dir = pathlib.Path(tempfile.mkdtemp())
        self.input_dir = self.tmp_dir / "input" / "patient_a"
        self.input_dir.mkdir(parents=True)
        shutil.copy(CCDA_SAMPLE, self.input_dir)
        (self.input_dir / "note_with_pdf.xml").write_text(_pdf_note_document(), encoding="utf-8")
        self.before = _listing(self.tmp_dir / "input")
        self.input_dir.chmod(stat.S_IRUSR | stat.S_IXUSR)  # read-only (not enforced when run as root)
        self.output_dir = self.tmp_dir / "out"

    def tearDown(self):
        self.input_dir.chmod(stat.S_IRWXU)
        shutil.rmtree(self.tmp_dir, ignore_errors=True)

    def test_everything_is_written_under_the_output_directory(self):
        main(str(self.input_dir), "spectacular", str(self.output_dir))

        self.assertEqual(self.before, _listing(self.tmp_dir / "input"))

        output_root = self.output_dir / "output"
        self.assertTrue((output_root / "s_files_generated.json").exists())
        self.assertTrue(list((output_root / "ps_frags").glob("source_condition.*.csv")))

        pdfs = list((output_root / "files").glob("*.pdf"))
        self.assertEqual(["0_note_with_pdf.xml.pdf"], [p.name for p in pdfs])
        notes = _read_csv(output_root / "ps_frags" / "source_note.note_with_pdf.xml.csv")
        self.assertEqual(["files/0_note_with_pdf.xml.pdf"], [n["m_binary_file_name"] for n in notes])

    def test_person_id_comes_from_the_folder_name(self):
        main(str(self.input_dir), "spectacular", str(self.output_dir))
        rows = _read_csv(next((self.output_dir / "output" / "ps_frags").glob("source_person.*.csv")))
        self.assertEqual(generate_patient_identifier("patient_a", salt="spectacular"), rows[0]["s_person_id"])


class TestOneFolderPerPatient(unittest.TestCase):
    """Two patients seen at the same hospital: both copies of the sample name the same care site,
    location and provider, which must each stay one row once the patients are stacked."""

    def setUp(self):
        self.tmp_dir = pathlib.Path(tempfile.mkdtemp())
        self.root = self.tmp_dir / "root"
        for patient in ["patient_a", "patient_b"]:
            (self.root / patient).mkdir(parents=True)
            shutil.copy(CCDA_SAMPLE, self.root / patient)
        (self.root / "empty_folder").mkdir()
        self.before = _listing(self.root)
        self.output_dir = self.tmp_dir / "out"

    def tearDown(self):
        shutil.rmtree(self.tmp_dir, ignore_errors=True)

    def test_patients_are_converted_and_stacked(self):
        patient_dirs = main_root(str(self.root), "spectacular", str(self.output_dir))
        self.assertEqual(["patient_a", "patient_b"], [p.name for p in patient_dirs])
        self.assertEqual(self.before, _listing(self.root))

        counts = combine_main_root(str(self.output_dir))
        ps_dir = self.output_dir / "output" / "ps"
        one_patient_dir = self.output_dir / "patient_a" / "output" / "ps"

        persons = _read_csv(ps_dir / "source_person.csv")
        self.assertEqual(sorted(generate_patient_identifier(p, salt="spectacular") for p in ["patient_a", "patient_b"]),
                         sorted(r["s_person_id"] for r in persons))
        self.assertEqual(2, len(_read_csv(ps_dir / "source_observation_period.csv")))

        for table in ["source_encounter", "source_condition", "source_result", "source_medication"]:
            self.assertEqual(2 * len(_read_csv(one_patient_dir / (table + ".csv"))), counts[table], table)

        # the same encounter in both patients' documents gets a different s_encounter_id for each
        encounters = _read_csv(ps_dir / "source_encounter.csv")
        self.assertEqual(1, len({e["s_id"] for e in encounters}))
        self.assertEqual(len(encounters), len({e["s_encounter_id"] for e in encounters}))

        for table, key in [("source_care_site", "k_care_site"), ("source_location", "k_location"),
                           ("source_provider", "k_provider")]:
            one_patient = _read_csv(one_patient_dir / (table + ".csv"))
            stacked = _read_csv(ps_dir / (table + ".csv"))
            self.assertTrue(one_patient, table)
            self.assertEqual(len(one_patient), len(stacked), table)
            self.assertEqual(len(stacked), len({r[key] for r in stacked}), table)

    def test_a_patient_folder_named_output_is_refused(self):
        (self.root / "output").mkdir()
        shutil.copy(CCDA_SAMPLE, self.root / "output")
        with self.assertRaises(ValueError):
            main_root(str(self.root), "spectacular", str(self.output_dir))

    def test_no_patient_folders_is_refused(self):
        with self.assertRaises(ValueError):
            main_root(str(self.root / "empty_folder"), "spectacular", str(self.output_dir))


class TestStackRefusesDuplicatePeople(unittest.TestCase):

    def test_same_person_in_two_folders_raises(self):
        tmp_dir = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, tmp_dir, True)
        ps_dirs = []
        for name in ["a", "b"]:
            d = tmp_dir / name
            d.mkdir()
            (d / "source_person.csv").write_text("s_person_id,s_gender\nsame-id,F\n", encoding="utf-8")
            ps_dirs.append(d)
        with self.assertRaises(ValueError):
            stack_patient_tables(ps_dirs, tmp_dir / "stacked")


if __name__ == "__main__":
    unittest.main()
