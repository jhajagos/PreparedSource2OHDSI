import csv
import pathlib
import os
import shutil
import tempfile
import unittest
import xml.etree.ElementTree as et
from preparedsource2ohdsi.prepared_source import SourceResultObject
from ..cda_to_prepared_source_fragments import (generate_patient_identifier, generate_encounter_identifier,
                                                parse_xml_file,
                                                extract_source_medication_ccda, extract_labs_source_result_ccda,
                                                extract_source_person_ccda, extract_vitals_source_result_ccda,
                                                extract_problems_source_condition_ccda,
                                                extract_problems_source_condition_ccda_with_type_fallback,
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

    def test_negated_medication_is_skipped(self):
        # negationInd="true" is how C-CDA writes "no known medications": it is not a drug exposure
        text = (current_directory / self.file_name).read_text(encoding="utf-8")
        all_meds = extract_source_medication_ccda(self.d1, self.spid, self.file_name)
        first = '<substanceAdministration classCode="SBADM" moodCode="INT">'
        negated_doc = et.ElementTree(et.fromstring(text.replace(
            first, '<substanceAdministration classCode="SBADM" moodCode="INT" negationInd="true">', 1).encode("utf-8")))
        meds = extract_source_medication_ccda(negated_doc, self.spid, self.file_name)
        self.assertEqual(len(all_meds) - 1, len(meds))
        self.assertNotIn(all_meds[0]["s_id"], [m["s_id"] for m in meds])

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

    def test_extract_source_person_fills_omop_codes(self):
        # The sample codes gender with HL7 v3 AdministrativeGender and race and ethnicity with the CDC code
        # set, neither of which the mapper resolves: the m_ fields carry the OMOP codes.
        person = extract_source_person_ccda(self.d1, self.spid, self.file_name)[0]
        self.assertEqual(("M", "2.16.840.1.113883.5.1"), (person["s_gender_code"], person["s_gender_code_type_oid"]))
        self.assertEqual(("Male", "M", "Administrative sex (HL7)", "2.16.840.1.113883.12.1"),
                         (person["m_gender"], person["m_gender_code"], person["m_gender_code_type"],
                          person["m_gender_code_type_oid"]))
        self.assertEqual("2054-5", person["s_race_code"])
        self.assertEqual(("Black or African American", "3", "Race", "ohdsi.race"),
                         (person["m_race"], person["m_race_code"], person["m_race_code_type"],
                          person["m_race_code_type_oid"]))
        self.assertEqual("2186-5", person["s_ethnicity_code"])
        self.assertEqual(("Not Hispanic or Latino", "Not Hispanic", "Ethnicity", "ohdsi.ethnicity"),
                         (person["m_ethnicity"], person["m_ethnicity_code"], person["m_ethnicity_code_type"],
                          person["m_ethnicity_code_type_oid"]))

    def test_omop_person_codes_only_for_known_codes_and_code_systems(self):
        from ..cda_to_prepared_source_fragments import add_omop_person_codes

        def person(**source):
            fields = ["gender", "race", "ethnicity"]
            row = {f"{p}_{f}{s}": None for p in ("s", "m") for f in fields for s in ("", "_code", "_code_type", "_code_type_oid")}
            row.update(source)
            return add_omop_person_codes(row)

        cdc = "2.16.840.1.113883.6.238"
        self.assertEqual("5", person(s_race_code="2106-3", s_race_code_type_oid=cdc)["m_race_code"])
        self.assertEqual("Hispanic", person(s_ethnicity_code="2135-2", s_ethnicity_code_type_oid=cdc)["m_ethnicity_code"])
        self.assertEqual("F", person(s_gender_code="F", s_gender_code_type_oid="2.16.840.1.113883.5.1")["m_gender_code"])
        # a detailed CDC race code, an undifferentiated gender, another code system or no code system: no m_ code
        self.assertIsNone(person(s_race_code="2108-9", s_race_code_type_oid=cdc)["m_race_code"])
        self.assertIsNone(person(s_gender_code="UN", s_gender_code_type_oid="2.16.840.1.113883.5.1")["m_gender_code"])
        self.assertIsNone(person(s_race_code="2106-3", s_race_code_type_oid="2.16.840.1.113883.5.104")["m_race_code"])
        self.assertIsNone(person(s_gender_code="M")["m_gender_code"])
    def test_numeric_value_reads_zeros_as_null(self):
        from ..cda_to_prepared_source_fragments import numeric_value
        for placeholder in ("00", "000", " 00 "):
            self.assertIsNone(numeric_value(placeholder))
        for number in ("0", "0.0", "0.01", "97.3", "100", "007"):
            self.assertEqual(number, numeric_value(number))
        self.assertIsNone(numeric_value(None))

    def test_vital_sign_recorded_as_00_has_no_numeric_value(self):
        # Some EHRs write value="00" where no measurement was taken: the row is kept, without a value
        text = (current_directory / self.file_name).read_text(encoding="utf-8")
        self.assertEqual(1, text.count('value="178" unit="cm"'))
        doc = et.ElementTree(et.fromstring(text.replace('value="178" unit="cm"', 'value="00" unit="cm"').encode("utf-8")))
        results = extract_vitals_source_result_ccda(doc, self.spid, self.file_name)
        by_unit = {r["s_result_unit"]: r for r in results}
        self.assertIsNone(by_unit["cm"]["s_result_numeric"])
        self.assertEqual("82", by_unit["kg"]["s_result_numeric"])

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

        self.assertEqual("c-cda:encounter:2.16.840.1.113883.1.13.99999.2:162", result_0["s_id"])
        self.assertEqual(generate_encounter_identifier(self.spid, ("2.16.840.1.113883.1.13.99999.2", "162")),
                         result_0["s_encounter_id"])
        self.assertIsNotNone(result_0["s_visit_start_datetime"])
        self.assertEqual("Inpatient", result_0["s_visit_type"])
        # code is nullFlavor="UNK" (no real ActEncounterCode) -- classified by the "inpatient" keyword
        self.assertEqual("IP", result_0["m_visit_type_code"])
        self.assertEqual("ohdsi.visit", result_0["m_visit_type_code_type_oid"])
        self.assertEqual("c-cda:care_site:Local Community Hospital Organization", result_0["k_care_site"])
        self.assertEqual("c-cda:provider:name:Dale_Owens", result_0["k_provider"])

    def test_encounter_id_is_unique_per_person(self):
        same_person = extract_source_encounter_ccda(self.d1, self.spid, self.file_name)[0]["s_encounter_id"]
        self.assertEqual(same_person, extract_source_encounter_ccda(self.d1, self.spid, "other.xml")[0]["s_encounter_id"])

        other_spid = generate_patient_identifier("samples/patient_2", salt="spectacular")
        other_person = extract_source_encounter_ccda(self.d1, other_spid, self.file_name)[0]["s_encounter_id"]
        self.assertNotEqual(same_person, other_person)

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


class TestProblemTypeCodes(unittest.TestCase):
    """A C-CDA 2.1 problem observation should take its code from the Problem Type (SNOMEDCT) value
    set, which has eight codes. These tests pin the lookup order: 55607006 first, then 404684003,
    then the other six codes together. An observation is not taken if its code is outside the value
    set or only a nullFlavor, if its code system is not SNOMED CT, or if it has negationInd="true".

    Every document here is synthetic. The ids and dates are made up, and so are the value codes,
    apart from 55607006 in the No Known Problems case."""

    SNOMED_CT = "2.16.840.1.113883.6.96"

    DOCUMENT_XML = """
    <ClinicalDocument xmlns="urn:hl7-org:v3" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance">
      <component>
        <structuredBody>
          <component>
            <section>
              <code code="11450-4" codeSystem="2.16.840.1.113883.6.1" displayName="Problem List" />
              <title>Problem List</title>{entries}
            </section>
          </component>
        </structuredBody>
      </component>
    </ClinicalDocument>
    """

    ENTRY_XML = """
              <entry>
                <act classCode="ACT" moodCode="EVN">
                  <code code="CONC" codeSystem="2.16.840.1.113883.5.6" displayName="Concern" />
                  <statusCode code="active" />
                  <entryRelationship typeCode="SUBJ">
                    <observation classCode="OBS" moodCode="EVN">
                      <templateId root="2.16.840.1.113883.10.20.22.4.4" />
                      <id root="00000000-0000-0000-0000-0000000000{index:02d}" />
                      <code code="{problem_code}" codeSystem="{problem_code_system}" displayName="Problem" />
                      <statusCode code="completed" />
                      <effectiveTime><low value="202001{index:02d}" /></effectiveTime>
                      <value xsi:type="CD" code="{value_code}" codeSystem="2.16.840.1.113883.6.96" displayName="Synthetic finding" />
                    </observation>
                  </entryRelationship>
                </act>
              </entry>"""

    NULL_FLAVOR_ENTRY_XML = """
              <entry>
                <act classCode="ACT" moodCode="EVN">
                  <code code="CONC" codeSystem="2.16.840.1.113883.5.6" displayName="Concern" />
                  <statusCode code="active" />
                  <entryRelationship typeCode="SUBJ">
                    <observation classCode="OBS" moodCode="EVN">
                      <templateId root="2.16.840.1.113883.10.20.22.4.4" />
                      <id root="00000000-0000-0000-0000-0000000001{index:02d}" />
                      <code nullFlavor="UNK" />
                      <statusCode code="completed" />
                      <effectiveTime><low value="202001{index:02d}" /></effectiveTime>
                      <value xsi:type="CD" code="{value_code}" codeSystem="2.16.840.1.113883.6.96" displayName="Synthetic finding" />
                    </observation>
                  </entryRelationship>
                </act>
              </entry>"""

    NEGATION_ENTRY_XML = """
              <entry>
                <act classCode="ACT" moodCode="EVN">
                  <code code="CONC" codeSystem="2.16.840.1.113883.5.6" displayName="Concern" />
                  <statusCode code="active" />
                  <entryRelationship typeCode="SUBJ">
                    <observation classCode="OBS" moodCode="EVN" negationInd="{negation_ind}">
                      <templateId root="2.16.840.1.113883.10.20.22.4.4" />
                      <id root="00000000-0000-0000-0000-0000000002{index:02d}" />
                      <code code="{problem_code}" codeSystem="2.16.840.1.113883.6.96" displayName="Problem" />
                      <statusCode code="completed" />
                      <effectiveTime><low value="202001{index:02d}" /></effectiveTime>
                      <value xsi:type="CD" code="{value_code}" codeSystem="2.16.840.1.113883.6.96" displayName="Synthetic finding" />
                    </observation>
                  </entryRelationship>
                </act>
              </entry>"""

    TWO_SECTION_DOCUMENT_XML = """
    <ClinicalDocument xmlns="urn:hl7-org:v3" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance">
      <component>
        <structuredBody>
          <component>
            <section>
              <code code="11450-4" codeSystem="2.16.840.1.113883.6.1" displayName="Problem List" />
              <title>Problem List</title>{problem_entries}
            </section>
          </component>
          <component>
            <section>
              <code code="75310-3" codeSystem="2.16.840.1.113883.6.1" displayName="Health Concerns Section" />
              <title>Health Concerns</title>{concern_entries}
            </section>
          </component>
        </structuredBody>
      </component>
    </ClinicalDocument>
    """

    @classmethod
    def document(cls, *problems):
        """One synthetic document. Each argument is (problem code, value code), or
        (problem code, code system, value code) when the code system is not SNOMED CT."""
        entries = []
        for index, problem in enumerate(problems, start=1):
            if len(problem) == 3:
                problem_code, problem_code_system, value_code = problem
            else:
                problem_code, value_code = problem
                problem_code_system = cls.SNOMED_CT
            entries.append(cls.ENTRY_XML.format(index=index, problem_code=problem_code,
                                                problem_code_system=problem_code_system,
                                                value_code=value_code))
        return et.ElementTree(et.fromstring(cls.DOCUMENT_XML.format(entries="".join(entries))))

    @classmethod
    def negation_document(cls, *problems):
        """One synthetic document. Each argument is (problem code, value code, negationInd), and a
        negationInd of None leaves the attribute out. The code system is always SNOMED CT."""
        entries = []
        for index, (problem_code, value_code, negation_ind) in enumerate(problems, start=1):
            if negation_ind is None:
                entries.append(cls.ENTRY_XML.format(index=index, problem_code=problem_code,
                                                    problem_code_system=cls.SNOMED_CT,
                                                    value_code=value_code))
            else:
                entries.append(cls.NEGATION_ENTRY_XML.format(index=index, problem_code=problem_code,
                                                             value_code=value_code,
                                                             negation_ind=negation_ind))
        return et.ElementTree(et.fromstring(cls.DOCUMENT_XML.format(entries="".join(entries))))

    @classmethod
    def two_section_document(cls, problem, concern):
        """One synthetic document, a Problems section and a Health Concerns section, one entry each.
        Each argument is (problem code, value code)."""
        return et.ElementTree(et.fromstring(cls.TWO_SECTION_DOCUMENT_XML.format(
            problem_entries=cls.ENTRY_XML.format(index=1, problem_code=problem[0],
                                                 problem_code_system=cls.SNOMED_CT,
                                                 value_code=problem[1]),
            concern_entries=cls.ENTRY_XML.format(index=2, problem_code=concern[0],
                                                 problem_code_system=cls.SNOMED_CT,
                                                 value_code=concern[1]))))

    @staticmethod
    def value_codes(doc):
        results = extract_problems_source_condition_ccda_with_type_fallback(doc, "spid", "test.xml")
        return [row["s_condition_code"] for row in results]

    @staticmethod
    def codes_and_types(doc):
        results = extract_problems_source_condition_ccda_with_type_fallback(doc, "spid", "test.xml")
        return [(row["s_condition_code"], row["m_condition_type_code"]) for row in results]

    def test_only_64572001(self):
        doc = self.document(("64572001", "11110001"), ("64572001", "11110002"))

        self.assertEqual(["11110001", "11110002"], self.value_codes(doc))

    def test_55607006_wins_over_282291009(self):
        doc = self.document(("282291009", "11110004"), ("55607006", "11110003"))

        self.assertEqual(["11110003"], self.value_codes(doc))

    def test_only_404684003(self):
        doc = self.document(("404684003", "11110005"))

        self.assertEqual(["11110005"], self.value_codes(doc))

    def test_404684003_wins_over_64572001(self):
        doc = self.document(("64572001", "11110007"), ("404684003", "11110006"))

        self.assertEqual(["11110006"], self.value_codes(doc))

    def test_remaining_codes_are_taken_in_document_order(self):
        doc = self.document(("64572001", "11110008"), ("282291009", "11110009"))

        self.assertEqual(["11110008", "11110009"], self.value_codes(doc))

    def test_code_system_outside_snomed_ct_is_not_taken(self):
        doc = self.document(("ASSERTION", "2.16.840.1.113883.5.4", "11110010"))
        self.assertEqual([], self.value_codes(doc))

        doc = self.document(("64572001", "11110011"), ("ASSERTION", "2.16.840.1.113883.5.4", "11110012"))
        self.assertEqual(["11110011"], self.value_codes(doc))

    def test_code_outside_the_value_set_is_not_taken(self):
        doc = self.document(("11119999", "11110013"))

        self.assertEqual([], self.value_codes(doc))

        doc = self.document(("11119999", "11110014"), ("64572001", "11110015"))

        self.assertEqual(["11110015"], self.value_codes(doc))

    def test_code_with_only_null_flavor_is_skipped(self):
        entries = self.NULL_FLAVOR_ENTRY_XML.format(index=1, value_code="11110016")
        entries += self.ENTRY_XML.format(index=2, problem_code="64572001",
                                         problem_code_system=self.SNOMED_CT, value_code="11110017")
        doc = et.ElementTree(et.fromstring(self.DOCUMENT_XML.format(entries=entries)))

        self.assertEqual(["11110017"], self.value_codes(doc))

    def test_55607006_wins_over_404684003(self):
        doc = self.document(("404684003", "11110018"), ("55607006", "11110019"))

        self.assertEqual(["11110019"], self.value_codes(doc))

    def test_direct_call_keeps_its_default_arguments(self):
        doc = self.document(("55607006", "11110020"), ("404684003", "11110021"), ("64572001", "11110022"))

        results = extract_problems_source_condition_ccda(doc, "spid", "test.xml")
        self.assertEqual(["11110020"], [row["s_condition_code"] for row in results])

        results = extract_problems_source_condition_ccda(doc, "spid", "test.xml", snomed_code="404684003")
        self.assertEqual(["11110021"], [row["s_condition_code"] for row in results])

    def test_negated_64572001_with_55607006_value_is_not_taken(self):
        # HL7's "No Known Problems" example: a negated 64572001 whose value is 55607006.
        doc = self.negation_document(("64572001", "55607006", "true"))

        self.assertEqual([], self.value_codes(doc))

    def test_negated_55607006_is_skipped_beside_a_plain_one(self):
        doc = self.negation_document(("55607006", "11110023", "true"), ("55607006", "11110024", None))

        self.assertEqual(["11110024"], self.value_codes(doc))

    def test_negated_55607006_does_not_count_toward_the_first_step(self):
        doc = self.negation_document(("55607006", "11110025", "true"),
                                     ("64572001", "11110026", None), ("64572001", "11110027", None))

        self.assertEqual(["11110026", "11110027"], self.value_codes(doc))

    def test_negation_false_is_taken(self):
        doc = self.negation_document(("64572001", "11110028", "false"))

        self.assertEqual(["11110028"], self.value_codes(doc))

    def test_no_known_conditions_as_the_specification_writes_it(self):
        # C-CDA 2.1 Problem Observation (V3): a negationInd of "true" with value 64572001 "Disease
        # (disorder)" indicates that the patient has no known conditions.
        doc = self.negation_document(("55607006", "64572001", "true"))

        self.assertEqual([], self.value_codes(doc))

    def test_main_reaches_the_third_step(self):
        import csv
        import glob
        import shutil
        import tempfile

        from ..cda_to_prepared_source_fragments import main

        # The sample's three 55607006 observations become 64572001, so the first two steps find
        # nothing and main() has to reach the third step before it writes a problem row.
        sample_path = current_directory / "samples/patient_1/Transition_of_Care_Referral_Summary.xml"
        sample_text = sample_path.read_text(encoding="utf-8")
        self.assertEqual(3, sample_text.count('code="55607006"'))

        working_directory = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, working_directory, True)
        pathlib.Path(working_directory, sample_path.name).write_text(
            sample_text.replace('code="55607006"', 'code="64572001"'), encoding="utf-8")

        main(working_directory, "spectacular")

        condition_files = glob.glob(str(pathlib.Path(working_directory, "output", "ps_frags",
                                                     "source_condition.*.csv")))
        self.assertEqual(1, len(condition_files))
        with open(condition_files[0], newline="", encoding="utf-8") as csv_file:
            rows = list(csv.DictReader(csv_file))

        self.assertEqual(["194828000", "44054006", "13644009", "194828000", "194828000"],
                         [row["s_condition_code"] for row in rows])

    def test_problems_section_entries_are_the_problem_list(self):
        doc = self.two_section_document(("64572001", "11110029"), ("64572001", "11110030"))

        self.assertEqual([("11110029", "OMOP4976913"), ("11110030", "OMOP4976890")],
                         self.codes_and_types(doc))

    def test_repository_sample_entries_are_the_problem_list(self):
        doc = parse_xml_file(current_directory / "samples/patient_1/Transition_of_Care_Referral_Summary.xml")

        results = extract_problems_source_condition_ccda_with_type_fallback(doc, "spid", "test.xml")
        self.assertEqual(3, len(results))
        for row in results:
            self.assertEqual("OMOP4976913", row["m_condition_type_code"])

    def test_direct_call_gets_the_problem_list_type_too(self):
        doc = self.document(("55607006", "11110031"))

        results = extract_problems_source_condition_ccda(doc, "spid", "test.xml")
        self.assertEqual(["OMOP4976913"], [row["m_condition_type_code"] for row in results])

    def test_repository_sample_is_unchanged(self):
        doc = parse_xml_file(current_directory / "samples/patient_1/Transition_of_Care_Referral_Summary.xml")

        self.assertEqual(["13644009", "194828000", "44054006"], sorted(self.value_codes(doc)))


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


class TestAppleFallbackType(unittest.TestCase):
    """The Apple Health extractor is the fallback on both result paths, and C-CDA vital signs
    organizers use the code it looks for, 46680005. Issue #32: only the Apple Health export, recognized
    by the file name the README gives or by the header Apple Health writes, keeps Patient self-tested;
    readings the extractor takes from any other file are typed EHR."""

    def setUp(self):
        self.tmp_dir = tempfile.mkdtemp()

    def tearDown(self):
        shutil.rmtree(self.tmp_dir, ignore_errors=True)

    def _copy_sample(self, sample_path, file_name=None):
        target = pathlib.Path(self.tmp_dir) / (file_name or os.path.basename(sample_path))
        shutil.copy(current_directory / sample_path, target)
        return target

    def _fragment_rows(self, pattern):
        rows = []
        fragment_dir = pathlib.Path(self.tmp_dir) / "output" / "ps_frags"
        for fragment in sorted(fragment_dir.glob(pattern)):
            with open(fragment, newline="", encoding="utf-8") as f:
                rows += list(csv.DictReader(f))
        return rows

    def test_c_cda_file_whose_vitals_section_is_unrecognized_is_typed_ehr(self):
        # The acceptance case in #32: the vitals section code is not found, so the readings come
        # through the Apple Health extractor.
        target = self._copy_sample(CCDA_SAMPLE)
        text = target.read_text(encoding="utf-8")
        self.assertEqual(1, text.count('code="8716-3"'))
        target.write_text(text.replace('code="8716-3"', 'code="00000-0"'), encoding="utf-8")

        main(self.tmp_dir, "spectacular")

        rows = self._fragment_rows("source_result.vital.apple.*.csv")
        self.assertGreater(len(rows), 0)
        for row in rows:
            self.assertTrue(row["s_source_system"].startswith("cda/"))
            self.assertNotEqual("OMOP5181830", row["m_source_code"])
            self.assertEqual("EHR", row["m_source"])
            self.assertEqual("OMOP4976890", row["m_source_code"])

    def test_c_cda_file_whose_lab_section_is_unrecognized_is_typed_ehr(self):
        target = self._copy_sample(CCDA_SAMPLE)
        text = target.read_text(encoding="utf-8")
        self.assertEqual(1, text.count('code="30954-2"'))
        text = text.replace('code="30954-2"', 'code="00000-0"')
        # the first lab organizer carries the code the Apple Health lab fallback looks for
        self.assertEqual(2, text.count('code="18719-5"'))
        text = text.replace('code="18719-5" codeSystem="2.16.840.1.113883.6.1" codeSystemName="LOINC"',
                            'code="386053000" codeSystem="2.16.840.1.113883.6.96" codeSystemName="SNOMED CT"', 1)
        target.write_text(text, encoding="utf-8")

        main(self.tmp_dir, "spectacular")

        rows = self._fragment_rows("source_result.lab.*.csv")
        self.assertGreater(len(rows), 0)
        for row in rows:
            self.assertNotEqual("OMOP5181830", row["m_source_code"])
            self.assertEqual("EHR", row["m_source"])
            self.assertEqual("OMOP4976890", row["m_source_code"])

    def _with_apple_health_export_header(self, target, title="Health Data Export", code="34109-9"):
        """Give a copied sample the title and document type of a real Apple Health export"""
        text = target.read_text(encoding="utf-8")
        title_tag = "<title>Synthetic Apple Health CDA sample (fabricated values)</title>"
        code_attribute = 'code="34133-9" codeSystem="2.16.840.1.113883.6.1"'
        self.assertEqual(1, text.count(title_tag))
        self.assertEqual(1, text.count(code_attribute))
        text = text.replace(title_tag, f"<title>{title}</title>")
        text = text.replace(code_attribute, f'code="{code}" codeSystem="2.16.840.1.113883.6.1"')
        target.write_text(text, encoding="utf-8")

    def test_renamed_apple_export_with_its_header_keeps_the_self_tested_type(self):
        # A renamed export (e.g. to keep the patient's name out of the file name) is recognized by
        # the header Apple Health writes.
        target = self._copy_sample(SYNTHETIC_APPLE_SAMPLE, "renamed_0123abcd.xml")
        self._with_apple_health_export_header(target)

        main(self.tmp_dir, "spectacular")

        rows = self._fragment_rows("source_result.*.csv")
        self.assertEqual(3, len(rows))
        for row in rows:
            self.assertEqual("OMOP5181830", row["m_source_code"])

    def test_renamed_file_with_only_part_of_the_apple_header_is_typed_ehr(self):
        for title, code in [("Health Data Export", "34133-9"), ("Continuity of Care Document", "34109-9")]:
            with self.subTest(title=title, code=code):
                shutil.rmtree(self.tmp_dir, ignore_errors=True)
                os.makedirs(self.tmp_dir)
                target = self._copy_sample(SYNTHETIC_APPLE_SAMPLE, "renamed_export.xml")
                self._with_apple_health_export_header(target, title=title, code=code)

                main(self.tmp_dir, "spectacular")

                rows = self._fragment_rows("source_result.*.csv")
                self.assertGreater(len(rows), 0)
                for row in rows:
                    self.assertEqual("OMOP4976890", row["m_source_code"])

    def test_renamed_apple_export_without_its_header_loses_the_self_tested_type(self):
        # The synthetic sample's header is not the one Apple Health writes, so renamed it is typed EHR.
        self._copy_sample(SYNTHETIC_APPLE_SAMPLE, "renamed_export.xml")

        main(self.tmp_dir, "spectacular")

        rows = self._fragment_rows("source_result.*.csv")
        self.assertGreater(len(rows), 0)
        for row in rows:
            self.assertEqual("EHR", row["m_source"])
            self.assertEqual("OMOP4976890", row["m_source_code"])

    def test_apple_health_export_is_recognized_by_file_name(self):
        from ..cda_to_prepared_source_fragments import is_apple_health_export

        self.assertTrue(is_apple_health_export("export_cda.xml"))
        self.assertTrue(is_apple_health_export(os.path.join("apple_health_export", "export_cda.xml")))
        self.assertFalse(is_apple_health_export("Export_CDA.xml"))
        self.assertFalse(is_apple_health_export("export_cda.xml.bak"))
        self.assertFalse(is_apple_health_export("renamed_export.xml"))

    def test_apple_health_export_is_recognized_by_header(self):
        from ..cda_to_prepared_source_fragments import has_apple_health_export_header, is_apple_health_export

        def doc(title, code, code_system="2.16.840.1.113883.6.1"):
            return et.ElementTree(et.fromstring(
                f'<ClinicalDocument xmlns="urn:hl7-org:v3"><code code="{code}" codeSystem="{code_system}"/>'
                f'<title>{title}</title></ClinicalDocument>'))

        apple = doc("Health Data Export", "34109-9")
        self.assertTrue(has_apple_health_export_header(apple))
        self.assertTrue(is_apple_health_export("renamed_0123abcd.xml", apple))
        self.assertTrue(has_apple_health_export_header(doc(" Health Data Export ", "34109-9")))
        self.assertFalse(has_apple_health_export_header(doc("Health Data Export", "34133-9")))
        self.assertFalse(has_apple_health_export_header(doc("Continuity of Care Document", "34109-9")))
        self.assertFalse(has_apple_health_export_header(doc("Health Data Export", "34109-9", "2.16.840.1.113883.6.96")))
        self.assertFalse(is_apple_health_export("renamed_0123abcd.xml"))  # no document: the name alone decides
        # The repository's C-CDA sample is not an Apple Health export
        self.assertFalse(has_apple_health_export_header(parse_xml_file(current_directory / CCDA_SAMPLE)))


class TestAppleEffectiveTime(unittest.TestCase):
    """The Apple Health extractor reads effectiveTime/low first and falls back to effectiveTime's
    value attribute. The repository samples are synthetic, and the single-reading documents made
    here are synthetic too: their id, dates and value are invented."""

    SYNTHETIC_READING_XML = """
    <ClinicalDocument xmlns="urn:hl7-org:v3" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance">
      <entry>
        <organizer classCode="CLUSTER" moodCode="EVN">
          <code code="46680005" codeSystem="2.16.840.1.113883.6.96" codeSystemName="SNOMED CT" displayName="Vital signs"/>
          <component>
            <observation classCode="OBS" moodCode="EVN">
              <id root="synthetic-reading-0001"/>
              <code code="0000-0" codeSystem="2.16.840.1.113883.6.1" codeSystemName="LOINC" displayName="Synthetic reading"/>
              {effective_time}
              <value xsi:type="PQ" value="987" unit="synthetic-unit"/>
            </observation>
          </component>
        </organizer>
      </entry>
    </ClinicalDocument>
    """

    def _extract_synthetic_reading(self, effective_time):
        document = self.SYNTHETIC_READING_XML.replace("{effective_time}", effective_time)
        xml_doc = et.ElementTree(et.fromstring(document))
        return extract_source_result_apple_cda(xml_doc, "synthetic-person", "synthetic.xml")

    def test_apple_sample_times_come_from_low(self):
        path = SYNTHETIC_APPLE_SAMPLE
        doc = parse_xml_file(current_directory / path)
        spid = generate_patient_identifier("samples/synthetic_apple_health", salt="spectacular")

        vital_results = extract_source_result_apple_cda(doc, spid, path)
        lab_results = extract_source_result_apple_cda(doc, spid, path, snomed_code="386053000")

        self.assertEqual(2, len(vital_results))
        self.assertEqual(1, len(lab_results))
        self.assertEqual(["2024-01-01 08:00:00+00:00", "2024-01-01 07:15:00+00:00"],
                         [str(result["s_obtained_datetime"]) for result in vital_results])
        self.assertEqual(["2024-01-02 07:30:00+00:00"],
                         [str(result["s_obtained_datetime"]) for result in lab_results])

    def test_value_attribute_is_read_when_there_is_no_low(self):
        doc = parse_xml_file(current_directory / CCDA_SAMPLE)
        results = extract_source_result_apple_cda(doc, "synthetic-person", CCDA_SAMPLE)

        self.assertEqual(7, len(results))
        self.assertEqual(["2013-07-10 22:00:00-05:00"] * 7,
                         [str(result["s_obtained_datetime"]) for result in results])

    def test_low_wins_over_the_value_attribute(self):
        results = self._extract_synthetic_reading(
            '<effectiveTime value="20991231235959+0000"><low value="20000102030405+0000"/></effectiveTime>')

        self.assertEqual(1, len(results))
        self.assertEqual("2000-01-02 03:04:05+00:00", str(results[0]["s_obtained_datetime"]))

    def test_low_without_a_value_falls_back_to_the_value_attribute(self):
        results = self._extract_synthetic_reading(
            '<effectiveTime value="20300102030405+0000"><low nullFlavor="UNK"/></effectiveTime>')

        self.assertEqual(1, len(results))
        self.assertEqual("2030-01-02 03:04:05+00:00", str(results[0]["s_obtained_datetime"]))

    def test_low_with_an_empty_value_falls_back_to_the_value_attribute(self):
        results = self._extract_synthetic_reading(
            '<effectiveTime value="20300102030405+0000"><low value=""/></effectiveTime>')

        self.assertEqual(1, len(results))
        self.assertEqual("2030-01-02 03:04:05+00:00", str(results[0]["s_obtained_datetime"]))

    def test_low_is_kept_across_two_effective_time_elements(self):
        low_first = self._extract_synthetic_reading(
            '<effectiveTime><low value="20000102030405+0000"/></effectiveTime>'
            '<effectiveTime value="20991231235959+0000"/>')
        low_second = self._extract_synthetic_reading(
            '<effectiveTime value="20991231235959+0000"/>'
            '<effectiveTime><low value="20000102030405+0000"/></effectiveTime>')

        for results in (low_first, low_second):
            self.assertEqual(1, len(results))
            self.assertEqual("2000-01-02 03:04:05+00:00", str(results[0]["s_obtained_datetime"]))

    def test_value_attribute_that_clean_datetime_cannot_read_leaves_no_time(self):
        # clean_datetime raises on the first value and returns the other two unchanged
        for value in ("20300102030405.125+0000", "2030", "   "):
            results = self._extract_synthetic_reading('<effectiveTime value="%s"/>' % value)

            self.assertEqual(1, len(results))
            self.assertIsNone(results[0]["s_obtained_datetime"])

    def test_reading_without_a_time_has_none(self):
        results = self._extract_synthetic_reading("")

        self.assertEqual(1, len(results))
        self.assertIsNone(results[0]["s_obtained_datetime"])


class TestAppleResultName(unittest.TestCase):
    """The Apple Health extractor writes a reading's displayName to s_name, and its fragment files
    have only the defined result columns. The repository sample used here is synthetic."""

    def setUp(self):
        self.tmp_dir = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.tmp_dir, True)
        self.sample = pathlib.Path(self.tmp_dir) / os.path.basename(SYNTHETIC_APPLE_SAMPLE)
        shutil.copy(current_directory / SYNTHETIC_APPLE_SAMPLE, self.sample)

    def _source_result_files(self):
        fragment_dir = pathlib.Path(self.tmp_dir) / "output" / "ps_frags"
        return sorted(fragment_dir.glob("source_result.*.csv"))

    def _fragment_rows(self, pattern):
        rows = []
        for fragment in sorted((pathlib.Path(self.tmp_dir) / "output" / "ps_frags").glob(pattern)):
            with open(fragment, newline="", encoding="utf-8") as csv_file:
                rows += list(csv.DictReader(csv_file))
        return rows

    def test_display_name_goes_to_s_name(self):
        path = SYNTHETIC_APPLE_SAMPLE
        doc = parse_xml_file(current_directory / path)
        spid = generate_patient_identifier("samples/synthetic_apple_health", salt="spectacular")

        vital_results = extract_source_result_apple_cda(doc, spid, path)
        lab_results = extract_source_result_apple_cda(doc, spid, path, snomed_code="386053000")
        results = vital_results + lab_results

        self.assertEqual(3, len(results))
        self.assertEqual({"2339-0": "Glucose [Mass/volume] in Blood",
                          "8867-4": "Heart rate",
                          "29463-7": "Body weight"},
                         {result["s_code"]: result["s_name"] for result in results})
        for result in results:
            self.assertNotIn("s_text", result)

    def test_fragment_file_has_only_the_defined_columns(self):
        main(self.tmp_dir, "spectacular")

        expected_header = list(SourceResultObject().dict_template().keys())
        self.assertEqual(50, len(expected_header))
        result_files = self._source_result_files()
        self.assertEqual(2, len(result_files))
        for fragment in result_files:
            with open(fragment, newline="", encoding="utf-8") as csv_file:
                header = next(csv.reader(csv_file))
            self.assertEqual(expected_header, header)

    def test_first_reading_without_a_display_name_is_written(self):
        text = self.sample.read_text(encoding="utf-8")
        self.assertEqual(1, text.count('displayName="Heart rate"'))
        self.sample.write_text(text.replace('displayName="Heart rate"', ""), encoding="utf-8")

        main(self.tmp_dir, "spectacular")

        rows = self._fragment_rows("source_result.vital.apple.*.csv")
        self.assertEqual(2, len(rows))
        self.assertEqual(["", "Body weight"], [row["s_name"] for row in rows])


if __name__ == '__main__':
    unittest.main()
