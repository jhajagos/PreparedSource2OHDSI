import csv
import pathlib
import os
import shutil
import tempfile
import unittest
import xml.etree.ElementTree as et
from ..cda_to_prepared_source_fragments import (generate_patient_identifier, parse_xml_file,
                                                extract_source_medication_ccda, extract_labs_source_result_ccda,
                                                extract_source_person_ccda, extract_vitals_source_result_ccda,
                                                extract_problems_source_condition_ccda,
                                                extract_source_procedures_ccda,
                                                extract_source_encounter_ccda, extract_source_care_site_ccda,
                                                extract_source_location_ccda, extract_source_provider_ccda,
                                                classify_visit_type_ccda, extract_source_result_apple_cda,
                                                main,
                                                )


file_directory = __file__
current_directory = pathlib.Path(os.path.abspath(os.path.split(file_directory)[0]))


class TestBasicFunctionality(unittest.TestCase):

    def test_parse_xml_file(self):
        cda = parse_xml_file(current_directory / "samples/patient_1/Transition_of_Care_Referral_Summary.xml")
        self.assertIsNotNone(cda)

    def test_pid(self):

        pid = generate_patient_identifier("./samples/patient_1", salt="spectacular")
        self.assertIsNotNone(pid)  # add assertion here

        self.assertNotEqual("./samples/patient_1", pid)


class TestPSConversion(unittest.TestCase):

    def setUp(self):
        self.file_name = "samples/patient_1/Transition_of_Care_Referral_Summary.xml"
        self.d1 = parse_xml_file(current_directory / self.file_name)
        self.spid = generate_patient_identifier("samples/patient_1", salt="spectacular")

    def test_extract_source_meds(self):
        results = extract_source_medication_ccda(self.d1, self.spid, self.file_name)

        self.assertNotEqual(0, len(results))

        result_0 = results[0]

        self.assertIsNotNone(result_0["s_person_id"])

        self.assertIsNotNone(result_0["s_drug_code"])

    def test_extract_source_lab_result(self):
        results = extract_labs_source_result_ccda(self.d1, self.spid, self.file_name)

        self.assertNotEqual(0, len(results))

        result_0 = results[0]

        self.assertIsNotNone(result_0["s_person_id"])

        self.assertIsNotNone(result_0["s_code"])

        for result in results:
            self.assertEqual("EHR", result["m_source"])
            self.assertEqual("OMOP4976890", result["m_source_code"])

    def test_extract_source_person(self):
        results = extract_source_person_ccda(self.d1, self.spid, self.file_name)
        self.assertEqual(1, len(results))
        result_0 = results[0]

        self.assertIsNotNone(result_0["s_gender_code"])

    def test_extract_source_vitals(self):

        results = extract_vitals_source_result_ccda(self.d1, self.spid, self.file_name)
        self.assertTrue(len(results) > 0)

        self.assertIsNotNone("s_result_numeric")

        for result in results:
            self.assertEqual("EHR", result["m_source"])
            self.assertEqual("OMOP4976890", result["m_source_code"])

    def test_extract_source_problems(self):
        results = extract_problems_source_condition_ccda(self.d1, self.spid, self.file_name)
        self.assertTrue(len(results) > 0)

        self.assertIsNotNone("s_result_numeric")

    def test_extract_source_procedures(self):
        results = extract_source_procedures_ccda(self.d1, self.spid, self.file_name)
        print(results)
        self.assertTrue(len(results) > 0)

    def test_extract_source_encounter(self):
        results = extract_source_encounter_ccda(self.d1, self.spid, self.file_name)
        self.assertEqual(1, len(results))
        result_0 = results[0]

        self.assertEqual("c-cda:encounter:2.16.840.1.113883.1.13.99999.2:162", result_0["s_encounter_id"])
        self.assertIsNotNone(result_0["s_visit_start_datetime"])
        self.assertEqual("Inpatient", result_0["s_visit_type"])
        # code is nullFlavor="UNK" (no real ActEncounterCode) -- classified by the "inpatient" keyword
        self.assertEqual("IP", result_0["m_visit_type_code"])
        self.assertEqual("ohdsi.visit", result_0["m_visit_type_code_type_oid"])
        self.assertEqual("c-cda:care_site:Local Community Hospital Organization", result_0["k_care_site"])
        self.assertEqual("c-cda:provider:name:Dale_Owens", result_0["k_provider"])

    def test_extract_source_care_site(self):
        results = extract_source_care_site_ccda(self.d1, self.file_name)
        self.assertEqual(1, len(results))
        self.assertEqual("Local Community Hospital Organization", results[0]["s_care_site_name"])
        self.assertIsNotNone(results[0]["k_location"])

    def test_extract_source_location(self):
        results = extract_source_location_ccda(self.d1, self.file_name)
        self.assertEqual(1, len(results))
        self.assertEqual("Portland", results[0]["s_city"])
        self.assertEqual("OR", results[0]["s_state"])

    def test_extract_source_provider(self):
        results = extract_source_provider_ccda(self.d1, self.file_name)
        self.assertEqual(1, len(results))
        self.assertEqual("c-cda:provider:name:Dale_Owens", results[0]["k_provider"])
        self.assertEqual("Dale Owens", results[0]["s_provider_name"])
        self.assertIsNone(results[0]["s_npi"])


class TestClassifyVisitType(unittest.TestCase):

    def test_direct_act_encounter_code_mapping(self):
        self.assertEqual(("Outpatient Visit", "OP"), classify_visit_type_ccda("AMB", None))
        self.assertEqual(("Emergency Room Visit", "ER"), classify_visit_type_ccda("EMER", None))
        self.assertEqual(("Inpatient Visit", "IP"), classify_visit_type_ccda("IMP", None))

    def test_keyword_fallback_when_no_code(self):
        self.assertEqual(("Inpatient Visit", "IP"), classify_visit_type_ccda(None, "Inpatient"))
        self.assertEqual(("Outpatient Visit", "OP"), classify_visit_type_ccda(None, "Private OP"))
        self.assertEqual(("Outpatient Visit", "OP"), classify_visit_type_ccda(None, None))


class TestEncounterNullFlavorSkip(unittest.TestCase):
    """A couple of files in the real corpus have <encounter><id nullFlavor="NA"/></encounter>
    placeholder stubs buried in a lab-result narrative act -- these carry no extractable data and
    must not become source_encounter rows."""

    ENCOUNTERS_SECTION_XML = """
    <ClinicalDocument xmlns="urn:hl7-org:v3">
      <component>
        <structuredBody>
          <component>
            <section>
              <code code="46240-8" codeSystem="2.16.840.1.113883.6.1" />
              <entry>
                <encounter classCode="ENC" moodCode="EVN">
                  <id nullFlavor="NA" />
                </encounter>
              </entry>
            </section>
          </component>
        </structuredBody>
      </component>
    </ClinicalDocument>
    """

    def setUp(self):
        self.doc = et.ElementTree(et.fromstring(self.ENCOUNTERS_SECTION_XML))

    def test_placeholder_encounter_is_skipped(self):
        self.assertEqual([], extract_source_encounter_ccda(self.doc, "spid", "test.xml"))

    def test_placeholder_encounter_yields_no_care_site_or_provider(self):
        self.assertEqual([], extract_source_care_site_ccda(self.doc, "test.xml"))
        self.assertEqual([], extract_source_provider_ccda(self.doc, "test.xml"))


SYNTHETIC_APPLE_SAMPLE = "samples/synthetic_apple_health/export_cda.xml"
CCDA_SAMPLE = "samples/patient_1/Transition_of_Care_Referral_Summary.xml"


class TestAppleResultExtraction(unittest.TestCase):
    """Every reading the Apple extractor returns carries the source type, and the caller can
    override it. The sample is synthetic (see the comment at the top of the XML file)."""

    def setUp(self):
        self.path = SYNTHETIC_APPLE_SAMPLE
        self.doc = parse_xml_file(current_directory / self.path)
        self.spid = generate_patient_identifier("samples/synthetic_apple_health", salt="spectacular")

    def test_default_type_is_patient_self_tested(self):
        results = extract_source_result_apple_cda(self.doc, self.spid, self.path)

        self.assertEqual(2, len(results))
        for result in results:
            self.assertEqual("Patient self-tested", result["m_source"])
            self.assertEqual("OMOP5181830", result["m_source_code"])
            self.assertEqual("Type", result["m_source_code_type"])
            self.assertEqual("ohdsi.type_concept", result["m_source_code_type_oid"])

    def test_lab_fallback_organizer_gets_the_same_type(self):
        # main() calls this function with snomed_code="386053000" when no C-CDA lab section
        # was found; the type has to be the same on that path.
        results = extract_source_result_apple_cda(self.doc, self.spid, self.path, snomed_code="386053000")

        self.assertEqual(1, len(results))
        self.assertEqual("Patient self-tested", results[0]["m_source"])
        self.assertEqual("OMOP5181830", results[0]["m_source_code"])

    def test_type_can_be_overridden(self):
        results = extract_source_result_apple_cda(self.doc, self.spid, self.path,
                                                  source_type="EHR", source_type_code="OMOP4976890")

        self.assertEqual(2, len(results))
        for result in results:
            self.assertEqual("EHR", result["m_source"])
            self.assertEqual("OMOP4976890", result["m_source_code"])


class TestMixedDirectory(unittest.TestCase):
    """A self-tested type must never land on an EHR row.

    The Apple extractor is selected by the fallback order in main(), not by recognising an Apple
    export: it runs only when the C-CDA result extractor found nothing, and it matches organizer
    code 46680005, which C-CDA vitals organizers use too. So a directory holding both kinds of
    document is where a mislabelled row would show up."""

    def setUp(self):
        self.tmp_dir = tempfile.mkdtemp()
        shutil.copy(current_directory / CCDA_SAMPLE, self.tmp_dir)
        shutil.copy(current_directory / SYNTHETIC_APPLE_SAMPLE, self.tmp_dir)

    def tearDown(self):
        shutil.rmtree(self.tmp_dir, ignore_errors=True)

    def _source_result_rows(self):
        rows = []
        fragment_dir = pathlib.Path(self.tmp_dir) / "output" / "ps_frags"
        for fragment in sorted(fragment_dir.glob("source_result.*.csv")):
            with open(fragment, newline="") as f:
                rows += list(csv.DictReader(f))
        return rows

    def test_apple_and_ccda_rows_get_their_own_type(self):
        main(self.tmp_dir, "spectacular")

        rows = self._source_result_rows()
        apple_rows = [row for row in rows if row["s_source_system"].startswith("cda/")]
        ccda_rows = [row for row in rows if row["s_source_system"].startswith("c-cda/")]

        self.assertEqual(3, len(apple_rows))
        self.assertEqual(15, len(ccda_rows))
        for row in apple_rows:
            self.assertEqual("OMOP5181830", row["m_source_code"])
        for row in ccda_rows:
            self.assertEqual("EHR", row["m_source"])
            self.assertEqual("OMOP4976890", row["m_source_code"])


if __name__ == '__main__':
    unittest.main()
