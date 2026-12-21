import unittest
import os
import shutil
import tempfile
from preparedsource2ohdsi.mapping_utilities import (map_table_column_names, column_names_to_align_to,
                                                    load_local_csv_file, dict_to_dataframe, load_true_csv_file,
                                                    read_user_drug_code_mappings, apply_user_drug_code_mappings)
from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()


class OutputObject(object):
    def __init__(self):
        pass

    def fields(self):
        return ["name", "uid", "reference"]


class TestTableOperations(unittest.TestCase):

    def test_mapping_column_names(self):

        columns = ["uid", "name", "description"]
        data = [
                ["d67lddjl5", "Rabbit", "A placental mammals that hops on four legs"],
                ["ddddgggg5", "Kangaroo", "A marsupial that hops on two legs"]
               ]

        sdf1 = spark.createDataFrame(data=data, schema=columns)
        sdf1 = map_table_column_names(sdf1, {"uid": "unique_identifier", "name": "full_name"})
        sdf1_columns = sdf1.columns

        self.assertEqual(["unique_identifier", "full_name"], sdf1_columns)

        sdf2 = spark.createDataFrame(data=data, schema=columns)
        sdf2 = map_table_column_names(sdf2, {"uid": "unique_identifier", "name": "full_name"}, include_unmatched_columns=True)
        sdf2_columns = sdf2.columns

        self.assertEqual(["unique_identifier", "full_name", "description"], sdf2_columns)

    def test_column_names_to_align_to(self):
        columns = ["uid", "name", "description"]
        data = [
            ["d67lddjl5", "Rabbit", "A placental mammals that hops on four legs"],
            ["ddddgggg5", "Kangaroo", "A marsupial that hops on two legs"]
        ]

        sdf1 = spark.createDataFrame(data=data, schema=columns)

        sdf2 = column_names_to_align_to(sdf1, OutputObject())

        sdf2_columns = sdf2.columns

        self.assertEqual(["name", "uid", "reference"], sdf2_columns)

        sdf3 = column_names_to_align_to(sdf1, OutputObject(), include_unmatched_columns=True)
        sdf3_columns = sdf3.columns

        self.assertEqual(["name", "uid", "reference", "description"], sdf3_columns)

    def test_load_local_csv_file(self):

        csv_sdf = load_local_csv_file(spark, "./gender_mappings.csv")

        self.assertEqual(["concept_name", "concept_code"], csv_sdf.columns)

        self.assertEqual(2, csv_sdf.count())

    def test_load_true_csv_file_reads_chosen_columns_as_text(self):
        # A CDC race code reads as a date and an OMOP race code as a number unless they are kept as text
        tmp_dir = tempfile.mkdtemp()
        try:
            path = os.path.join(tmp_dir, "source_person.csv")
            with open(path, "w") as f:
                f.write("s_person_id,s_race_code,m_race_code,s_birth_datetime\n0042,2106-3,5,1954-11-25 00:00:00\n")

            inferred = load_true_csv_file(spark, path)
            self.assertNotEqual("string", dict(inferred.dtypes)["m_race_code"])

            sdf = load_true_csv_file(spark, path, is_string_column=lambda c: c.endswith(("_code", "_id")))
            types = dict(sdf.dtypes)
            self.assertEqual(("string", "string", "string"), (types["s_person_id"], types["s_race_code"], types["m_race_code"]))
            self.assertEqual("timestamp", types["s_birth_datetime"])  # other columns keep their inferred type
            row = sdf.collect()[0]
            self.assertEqual(("0042", "2106-3", "5"), (row.s_person_id, row.s_race_code, row.m_race_code))
        finally:
            shutil.rmtree(tmp_dir, ignore_errors=True)

    def test_dict_to_dataframe(self):

        dict_to_convert = {"A": 5, "B": 11, "Z": 22}

        sdf = dict_to_dataframe(spark, dict_to_convert, ("letter", "number"))

        self.assertEqual(3, sdf.count())

        self.assertEqual(["letter", "number"], sdf.columns)

        result = sdf.toPandas().values.tolist()

        self.assertEqual(["A", 5], result[0])


if __name__ == '__main__':
    unittest.main()

class TestUserDrugCodeMappings(unittest.TestCase):
    HEADER = "s_drug_code,s_drug_code_type_oid,m_drug_code,m_drug_code_type,m_drug_code_type_oid,m_drug_text,comment\n"
    FLU = "9999901,2.16.840.1.113883.6.88,153,CVX,2.16.840.1.113883.12.292,,newer than the vocabulary\n"

    def setUp(self):
        self.tmp_dir = tempfile.mkdtemp()

    def tearDown(self):
        shutil.rmtree(self.tmp_dir, ignore_errors=True)

    def _file(self, text, encoding="utf-8"):
        path = os.path.join(self.tmp_dir, "drug_code_mappings.csv")
        with open(path, "w", encoding=encoding, newline="") as f:
            f.write(text)
        return path

    def test_reads_rows_and_skips_blank_lines(self):
        rows = read_user_drug_code_mappings(self._file(self.HEADER + self.FLU + ",,,,,,\n", encoding="utf-8-sig"))
        self.assertEqual([{"s_drug_code": "9999901", "s_drug_code_type_oid": "2.16.840.1.113883.6.88",
                           "m_drug_code": "153", "m_drug_code_type": "CVX",
                           "m_drug_code_type_oid": "2.16.840.1.113883.12.292", "m_drug_text": None}], rows)

    def test_rejects_a_missing_column_an_empty_field_or_a_code_mapped_twice(self):
        with self.assertRaisesRegex(ValueError, "missing the column"):
            read_user_drug_code_mappings(self._file("s_drug_code,m_drug_code\n1,2\n"))
        with self.assertRaisesRegex(ValueError, "line 2"):
            read_user_drug_code_mappings(self._file(self.HEADER + "9999901,2.16.840.1.113883.6.88,153,CVX,,,\n"))
        with self.assertRaisesRegex(ValueError, "already mapped on line 2"):
            read_user_drug_code_mappings(self._file(self.HEADER + self.FLU + self.FLU))

    def test_sets_the_m_drug_code_of_matching_rows_only(self):
        rows = read_user_drug_code_mappings(self._file(self.HEADER + self.FLU))
        columns = ["g_id", "s_drug_code", "s_drug_code_type_oid", "s_drug_text", "m_drug_code"]
        sdf = spark.createDataFrame([
            ["1", "9999901", "2.16.840.1.113883.6.88", "a vaccine newer than the vocabulary", None],  # mapped
            ["2", "9999901", "2.16.840.1.113883.6.69", "same code, NDC", None],         # another code system
            ["3", "198051", "2.16.840.1.113883.6.88", "omeprazole", "keep"],            # another code
            ["4", None, None, None, None]], schema=", ".join(c + " string" for c in columns))
        result = {r["g_id"]: r for r in apply_user_drug_code_mappings(spark, sdf, rows).collect()}

        self.assertEqual(("153", "CVX", "2.16.840.1.113883.12.292"),
                         (result["1"]["m_drug_code"], result["1"]["m_drug_code_type"], result["1"]["m_drug_code_type_oid"]))
        self.assertEqual("a vaccine newer than the vocabulary", result["1"]["s_drug_text"])
        self.assertIsNone(result["2"]["m_drug_code"])
        self.assertEqual("keep", result["3"]["m_drug_code"])
        self.assertIsNone(result["4"]["m_drug_code_type_oid"])
        self.assertEqual(4, len(result))
        self.assertEqual(columns + ["m_drug_code_type", "m_drug_code_type_oid", "m_drug_text"],
                         apply_user_drug_code_mappings(spark, sdf, rows).columns)
