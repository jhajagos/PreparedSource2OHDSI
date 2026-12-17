"""The mapper's no-go identifier checks (run_identifier_checks in map_prepared_source_to_ohdsi_cdm.py)."""
import csv
import glob
import os
import shutil
import tempfile
import unittest

from pyspark.sql import SparkSession

from ..map_prepared_source_to_ohdsi_cdm import IdentifierCheckError, run_identifier_checks

PERSON_COLUMNS = ["s_person_id", "s_gender", "i_exclude"]
ENCOUNTER_COLUMNS = ["s_encounter_id", "s_person_id", "s_visit_start_datetime", "i_exclude"]
CONDITION_COLUMNS = ["s_person_id", "s_encounter_id", "s_condition_code", "i_exclude"]


class TestIdentifierChecks(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.builder.master("local[1]").appName("identifier_checks") \
            .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2").getOrCreate()

    def setUp(self):
        self.tmp_dir = tempfile.mkdtemp()
        self.check_path = self.tmp_dir + "/identifier_checks/"

    def tearDown(self):
        shutil.rmtree(self.tmp_dir, ignore_errors=True)

    def tables(self, persons, encounters, conditions=()):
        def sdf(rows, columns):
            return self.spark.createDataFrame(list(rows), ", ".join(f"{c} string" for c in columns))
        return {"source_person": sdf(persons, PERSON_COLUMNS),
                "source_encounter": sdf(encounters, ENCOUNTER_COLUMNS),
                "source_condition": sdf(conditions, CONDITION_COLUMNS),
                "source_care_site": sdf([("cs1",)], ["k_care_site"])}

    def output(self, check_name):
        files = glob.glob(os.path.join(self.check_path, check_name + ".csv", "*.csv"))
        rows = []
        for f in files:
            with open(f, newline="") as fh:
                rows += list(csv.DictReader(fh))
        return rows

    def good_tables(self):
        return self.tables(
            persons=[("p1", "F", None), ("p2", "M", None)],
            encounters=[("e1", "p1", "2020-01-01", None), ("e2", "p2", "2020-01-02", None)],
            conditions=[("p1", "e1", "C1", None), ("p2", "e2", "C2", None), ("p2", None, "C3", None)])

    def test_clean_source_passes_and_writes_empty_results(self):
        run_identifier_checks(self.good_tables(), self.check_path)
        for name in ["duplicate_s_person_id", "duplicate_s_encounter_id",
                     "s_encounter_id_with_more_than_one_s_person_id"]:
            self.assertTrue(os.path.isdir(os.path.join(self.check_path, name + ".csv")), name)
            self.assertEqual([], self.output(name), name)

    def test_duplicate_person(self):
        tables = self.tables(persons=[("p1", "F", None), ("p1", "M", None), ("p2", "M", None)],
                             encounters=[("e1", "p1", "2020-01-01", None)])
        with self.assertRaises(IdentifierCheckError) as cm:
            run_identifier_checks(tables, self.check_path)
        self.assertIn("s_person_id is not unique", str(cm.exception))
        rows = self.output("duplicate_s_person_id")
        self.assertEqual([("p1", "F", "2"), ("p1", "M", "2")],
                         sorted((r["s_person_id"], r["s_gender"], r["g_n_rows"]) for r in rows))
        self.assertEqual([], self.output("duplicate_s_encounter_id"))

    def test_duplicate_encounter(self):
        tables = self.tables(persons=[("p1", "F", None)],
                             encounters=[("e1", "p1", "2020-01-01", None), ("e1", "p1", "2020-01-05", None)])
        with self.assertRaises(IdentifierCheckError) as cm:
            run_identifier_checks(tables, self.check_path)
        self.assertIn("s_encounter_id is not unique", str(cm.exception))
        self.assertNotIn("more than one s_person_id", str(cm.exception))
        rows = self.output("duplicate_s_encounter_id")
        self.assertEqual(["2020-01-01", "2020-01-05"], sorted(r["s_visit_start_datetime"] for r in rows))

    def test_encounter_shared_by_two_people_in_another_table(self):
        tables = self.good_tables()
        tables["source_condition"] = tables["source_condition"].union(
            self.spark.createDataFrame([("p2", "e1", "C4", None), ("p2", "e1", "C5", None)],
                                       ", ".join(f"{c} string" for c in CONDITION_COLUMNS)))
        with self.assertRaises(IdentifierCheckError) as cm:
            run_identifier_checks(tables, self.check_path)
        self.assertIn("belongs to more than one s_person_id", str(cm.exception))
        rows = self.output("s_encounter_id_with_more_than_one_s_person_id")
        self.assertEqual([("e1", "p1", "source_condition", "1", "2"),
                          ("e1", "p1", "source_encounter", "1", "2"),
                          ("e1", "p2", "source_condition", "2", "2")],
                         sorted((r["s_encounter_id"], r["s_person_id"], r["g_source_table_name"], r["g_n_rows"],
                                 r["g_n_persons"]) for r in rows))

    def test_excluded_and_empty_rows_are_not_checked(self):
        tables = self.tables(
            persons=[("p1", "F", None), ("p1", "F", "1"), ("", "F", None), ("", "M", None)],
            encounters=[("e1", "p1", "2020-01-01", None), ("e1", "p2", "2020-01-02", "1"),
                        ("", "p1", "2020-01-03", None), ("", "p1", "2020-01-04", None)])
        run_identifier_checks(tables, self.check_path)

    def test_a_passing_run_replaces_an_earlier_failure(self):
        tables = self.tables(persons=[("p1", "F", None), ("p1", "M", None)], encounters=[])
        with self.assertRaises(IdentifierCheckError):
            run_identifier_checks(tables, self.check_path)
        self.assertEqual(2, len(self.output("duplicate_s_person_id")))

        run_identifier_checks(self.good_tables(), self.check_path)
        self.assertEqual([], self.output("duplicate_s_person_id"))


if __name__ == "__main__":
    unittest.main()
