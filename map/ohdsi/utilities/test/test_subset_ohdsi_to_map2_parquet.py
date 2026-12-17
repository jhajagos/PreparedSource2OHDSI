"""Subsetting a mapped OHDSI CDM and building the map2 parquet tables (subset_ohdsi_to_map2_parquet.py)."""
import datetime
import gzip
import shutil
import tempfile
import unittest

from pyspark.sql import SparkSession

from ..subset_ohdsi_to_map2_parquet import build_map2_tables, date_window, julian_day, main, read_person_ids

D = datetime.date
DT = datetime.datetime

SCHEMAS = {
    "person": "person_id long, year_of_birth int, month_of_birth int, day_of_birth int, gender_concept_id int, "
              "ethnicity_concept_id int, race_concept_id int, person_source_value string",
    "visit_occurrence": "visit_occurrence_id long, person_id long, visit_concept_id int, visit_start_date date, "
                        "visit_end_date date, visit_type_concept_id int, care_site_id long, "
                        "admitted_from_concept_id int, discharged_to_concept_id int",
    "condition_occurrence": "condition_occurrence_id long, person_id long, condition_concept_id int, "
                            "condition_start_date date, condition_type_concept_id int, "
                            "condition_status_concept_id int, condition_source_concept_id int, "
                            "visit_occurrence_id long",
    "procedure_occurrence": "procedure_occurrence_id long, person_id long, procedure_concept_id int, "
                            "procedure_date date, procedure_type_concept_id int, modifier_concept_id int, "
                            "procedure_source_concept_id int, visit_occurrence_id long",
    "measurement": "measurement_id long, person_id long, measurement_concept_id int, measurement_date date, "
                   "measurement_datetime timestamp, operator_concept_id int, value_as_number double, "
                   "value_as_concept_id int, unit_concept_id int, measurement_source_concept_id int, "
                   "visit_occurrence_id long",
    "observation": "observation_id long, person_id long, observation_concept_id int, observation_date date, "
                   "observation_datetime timestamp, value_as_number double, value_as_concept_id int, "
                   "qualifier_concept_id int, unit_concept_id int, observation_source_concept_id int, "
                   "visit_occurrence_id long",
    "drug_exposure": "drug_exposure_id long, person_id long, drug_concept_id int, drug_exposure_start_date date, "
                     "drug_exposure_end_date date, drug_type_concept_id int, route_concept_id int, "
                     "drug_source_concept_id int, visit_occurrence_id long",
    "death": "person_id long, death_date date",
}

CONCEPTS = [(0, "No matching concept", "No matching concept", "None"), (8507, "MALE", "M", "Gender"),
            (8532, "FEMALE", "F", "Gender"), (9201, "Inpatient Visit", "IP", "Visit"),
            (32817, "EHR", "OMOP4976890", "Type Concept"), (201826, "Type 2 diabetes mellitus", "44054006", "SNOMED"),
            (4273391, "Suture", "18557009", "SNOMED"), (3004410, "Hemoglobin A1c", "4548-4", "LOINC"),
            (8554, "percent", "%", "UCUM"), (4058243, "Smoker", "77176002", "SNOMED"),
            (1503297, "metformin", "6809", "RxNorm")]


class TestMap2Helpers(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.builder.master("local[1]").appName("map2") \
            .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2") \
            .config("spark.sql.session.timeZone", "UTC").getOrCreate()

    def test_julian_day_matches_postgres(self):
        # Postgres: to_char(date '1970-01-01', 'J') = 2440588; to_char(date '2000-01-01', 'J') = 2451545
        days = [julian_day(d) for d in ("date'1970-01-01'", "date'2000-01-01'", "cast(null as date)")]
        row = self.spark.sql(f"select {days[0]} a, {days[1]} b, {days[2]} c").collect()[0]
        self.assertEqual((2440588, 2451545, None), (row.a, row.b, row.c))

    def test_date_window(self):
        self.assertEqual("1 = 1", date_window("d"))
        self.assertEqual("d >= date'2017-07-01'", date_window("d", start_date="2017-07-01"))
        self.assertEqual("d >= date'2017-07-01' and d < date'2025-07-01'",
                         date_window("d", "2017-07-01", "2025-07-01"))


class TestBuildMap2Tables(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.builder.master("local[1]").appName("map2") \
            .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2") \
            .config("spark.sql.session.timeZone", "UTC").getOrCreate()

    def setUp(self):
        self.tmp_dir = tempfile.mkdtemp()
        self.output = self.tmp_dir + "/map2"

    def tearDown(self):
        shutil.rmtree(self.tmp_dir, ignore_errors=True)

    def sdf(self, table, rows):
        return self.spark.createDataFrame(rows, SCHEMAS[table])

    def tables(self):
        # Person 1 and 2 are kept, person 3 is not; visit 11 is inside the window, 12 before it
        return {
            "person": self.sdf("person", [(1, 1950, 6, 15, 8507, 0, 0, "p1"), (2, 1980, None, None, 8532, 0, 0, "p2"),
                                          (3, 1990, 1, 1, 8507, 0, 0, "p3")]),
            "visit_occurrence": self.sdf("visit_occurrence", [
                (11, 1, 9201, D(2020, 3, 1), D(2020, 3, 4), 32817, 100, None, None),
                (12, 1, 9201, D(2010, 1, 1), D(2010, 1, 2), 32817, None, None, None),
                (31, 3, 9201, D(2020, 3, 1), D(2020, 3, 2), 32817, 100, None, None)]),
            "condition_occurrence": self.sdf("condition_occurrence", [
                (1, 1, 201826, D(2020, 3, 2), 32817, None, 0, 11),
                (2, 1, 0, D(2020, 3, 2), 32817, None, 0, 11),          # not mapped: dropped
                (3, 3, 201826, D(2020, 3, 2), 32817, None, 0, 31)]),   # person not kept
            "procedure_occurrence": self.sdf("procedure_occurrence", [
                (1, 1, 4273391, D(2020, 3, 3), 32817, None, 0, 11)]),
            "measurement": self.sdf("measurement", [
                (1, 1, 3004410, D(2020, 3, 2), DT(2020, 3, 2, 8, 0, 0), None, 7.1, None, 8554, 0, 11),
                (2, 2, 3004410, D(2021, 5, 5), DT(2021, 5, 5, 0, 0, 0), None, 5.0, None, 8554, 0, None)]),
            "observation": self.sdf("observation", [
                (1, 1, 4058243, D(2020, 3, 1), DT(2020, 3, 1, 0, 0, 0), None, 4058243, None, None, 0, 11)]),
            "drug_exposure": self.sdf("drug_exposure", [
                (1, 1, 1503297, D(2020, 3, 1), D(2020, 3, 31), 32817, None, 0, 11),
                (2, 1, 1503297, D(2026, 1, 1), D(2026, 1, 31), 32817, None, 0, None)]),  # after the window
            "death": self.sdf("death", [(2, D(2022, 1, 1)), (3, D(2022, 1, 1))]),
        }

    def concept_sdf(self):
        return self.spark.createDataFrame(
            CONCEPTS, "concept_id int, concept_name string, concept_code string, vocabulary_id string")

    def care_site_sdf(self):
        return self.spark.createDataFrame([(100, "General Hospital")], "care_site_id long, care_site_name string")

    def build(self, person_ids=(1, 2), **kwargs):
        concept_sdf = self.concept_sdf()
        care_site_sdf = self.care_site_sdf()
        person_id_sdf = None
        if person_ids is not None:
            person_id_sdf = self.spark.createDataFrame([(p,) for p in person_ids], "person_id long")
        written = build_map2_tables(self.spark, self.tables(), concept_sdf, care_site_sdf, self.output,
                                    person_id_sdf=person_id_sdf, start_date="2015-01-01", end_date="2025-01-01",
                                    **kwargs)
        return {name: self.spark.read.parquet(path).collect() for name, path in written.items()}

    def rows(self, result, name):
        return result[name]

    def test_writes_every_map2_table_as_parquet(self):
        result = self.build()
        self.assertEqual({"map2_person", "map2_visit_occurrence", "map2_person_visit_occurrence",
                          "map2_condition_occurrence", "map2_procedure_occurrence", "map2_observation",
                          "map2_measurement", "map2_drug_exposure", "map2_death"}, set(result))

    def test_person(self):
        persons = {r.person_id: r for r in self.rows(self.build(), "map2_person")}
        self.assertEqual({1, 2}, set(persons))
        self.assertEqual(D(1950, 6, 15), persons[1].birth_date)
        self.assertEqual(2433448, persons[1].birth_julian_day)  # to_char(date '1950-06-15', 'J')
        self.assertEqual("MALE", persons[1].gender_concept_name)
        self.assertIsNone(persons[2].birth_date)  # no month or day of birth, as in the Postgres version

    def test_visit_window_age_and_care_site(self):
        visits = self.rows(self.build(), "map2_visit_occurrence")
        self.assertEqual([11], [v.visit_occurrence_id for v in visits])
        visit = visits[0]
        self.assertEqual(69, visit.age_at_visit_start_in_years_int)
        self.assertEqual(25462, visit.age_at_visit_start_in_days)
        self.assertEqual("General Hospital", visit.care_site_name)
        self.assertEqual("Inpatient Visit", visit.visit_concept_name)
        self.assertEqual("p1", visit.person_source_value)
        self.assertEqual([11], [r.visit_occurrence_id for r in self.rows(self.build(), "map2_person_visit_occurrence")])

    def test_events_are_subset_windowed_and_mapped(self):
        result = self.build()
        conditions = self.rows(result, "map2_condition_occurrence")
        self.assertEqual([1], [c.condition_occurrence_id for c in conditions])
        self.assertEqual("44054006", conditions[0].condition_concept_code)
        self.assertEqual([1], [d.drug_exposure_id for d in self.rows(result, "map2_drug_exposure")])
        self.assertEqual([2], [d.person_id for d in self.rows(result, "map2_death")])

    def test_day_of_visit_and_values(self):
        result = self.build()
        measurements = {m.measurement_id: m for m in self.rows(result, "map2_measurement")}
        self.assertEqual(1, measurements[1].measurement_day_of_visit)
        self.assertIsNone(measurements[2].measurement_day_of_visit)  # no visit
        self.assertEqual(1583136000.0, measurements[1].measurement_epoch)  # 2020-03-02 08:00:00 UTC
        self.assertEqual((1, 0), (measurements[1].has_value_as_number, measurements[1].has_value_as_concept_only))
        self.assertEqual("%", measurements[1].unit_concept_code)
        observation = self.rows(result, "map2_observation")[0]
        self.assertEqual((0, 1), (observation.has_value_as_number, observation.has_value_as_concept_only))
        self.assertEqual(2, self.rows(result, "map2_procedure_occurrence")[0].procedure_day_of_visit)

    def test_no_person_file_keeps_everyone(self):
        persons = self.rows(self.build(person_ids=None), "map2_person")
        self.assertEqual({1, 2, 3}, {p.person_id for p in persons})

    def test_write_subset_tables_and_partitions(self):
        self.build(write_subset_tables=True, n_partitions=2)
        subset_person = self.spark.read.parquet(self.output + "/person.parquet")
        self.assertEqual({1, 2}, {r.person_id for r in subset_person.collect()})

    def test_read_person_ids_from_csv(self):
        path = self.tmp_dir + "/ids.csv"
        with open(path, "w") as f:
            f.write("mrn,pid\na,1\nb,1\nc,\n")
        ids = read_person_ids(self.spark, path, "pid")
        self.assertEqual([1], [r.person_id for r in ids.collect()])
        with self.assertRaises(ValueError):
            read_person_ids(self.spark, path, "person_id")

    def write_catalog(self):
        """Write the OMOP tables as parquet and return a catalog like the one the mapper writes"""
        tables = dict(self.tables(), care_site=self.care_site_sdf())
        catalog = {"ohdsi": {}, "concept": {"concept": self.tmp_dir + "/cdm/concept.parquet"}}
        self.concept_sdf().write.parquet(catalog["concept"]["concept"])
        for table, sdf in tables.items():
            catalog["ohdsi"][table] = self.tmp_dir + f"/cdm/{table}.parquet"
            sdf.write.parquet(catalog["ohdsi"][table])
        return catalog

    def run_main_with_person_file(self, person_file_path, person_id_column):
        written = main(self.spark, self.write_catalog(), self.output, person_file_path=person_file_path,
                       person_id_column=person_id_column, start_date="2015-01-01", end_date="2025-01-01")
        return {name: self.spark.read.parquet(path).collect() for name, path in written.items()}

    def test_main_subsets_to_persons_in_a_csv_file(self):
        # Extra columns, a repeated id and a blank id; person 3 is in the CDM but not in the file
        path = self.tmp_dir + "/cohort.csv"
        with open(path, "w") as f:
            f.write("mrn,cohort_person_id\nA100,1\nA100,1\nB200,2\nC300,\n")
        result = self.run_main_with_person_file(path, "cohort_person_id")
        self.assertEqual({1, 2}, {r.person_id for r in result["map2_person"]})
        self.assertEqual([11], [r.visit_occurrence_id for r in result["map2_visit_occurrence"]])
        self.assertEqual([1], [r.condition_occurrence_id for r in result["map2_condition_occurrence"]])
        self.assertEqual([2], [r.person_id for r in result["map2_death"]])

    def test_main_reads_a_compressed_csv_file(self):
        path = self.tmp_dir + "/cohort.csv.gz"
        with gzip.open(path, "wt") as f:
            f.write("person_id\n2\n")
        result = self.run_main_with_person_file(path, "person_id")
        self.assertEqual([2], [r.person_id for r in result["map2_person"]])
        self.assertEqual([], result["map2_visit_occurrence"])
        self.assertEqual([2], [r.person_id for r in result["map2_measurement"]])

    def test_main_subsets_to_persons_in_a_parquet_table(self):
        # A parquet directory with string ids, an extra column, a repeated id and a null id
        path = self.tmp_dir + "/cohort_ids"
        self.spark.createDataFrame([("A100", "1"), ("A100", "1"), ("B200", "2"), ("C300", None)],
                                   "mrn string, pid string").coalesce(2).write.parquet(path)
        result = self.run_main_with_person_file(path, "pid")
        self.assertEqual({1, 2}, {r.person_id for r in result["map2_person"]})
        self.assertEqual([11], [r.visit_occurrence_id for r in result["map2_visit_occurrence"]])
        self.assertEqual([1], [r.condition_occurrence_id for r in result["map2_condition_occurrence"]])
        self.assertEqual([2], [r.person_id for r in result["map2_death"]])

    def test_read_person_ids_from_a_parquet_file_without_the_column(self):
        path = self.tmp_dir + "/cohort.parquet"
        self.spark.createDataFrame([(1,)], "subject_id long").write.parquet(path)
        with self.assertRaises(ValueError):
            read_person_ids(self.spark, path, "person_id")


if __name__ == "__main__":
    unittest.main()
