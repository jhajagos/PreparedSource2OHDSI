from pyspark.sql import SparkSession
from pyspark import SparkConf
from pyspark.sql.utils import AnalysisException
import json
import argparse
import logging
from preparedsource2ohdsi import mapping_utilities
from preparedsource2ohdsi import prepared_source
import pprint
logging.basicConfig(level=logging.INFO)


# Codes, code systems, identifiers and keys are text even when every value looks like a number or a date:
# CDC race 2106-3 reads as a date, OMOP race 5 as a number, and a code read one way in one table and another
# way in the next cannot be compared.
TEXT_COLUMN_SUFFIXES = ("_code", "_code_type", "_code_type_oid", "_id")


def is_prepared_source_text_column(column_name):
    """True for a prepared source column that is always read as text"""
    return column_name.endswith(TEXT_COLUMN_SUFFIXES) or column_name.startswith("k_")


def main(config, spark):

    prepared_source_map = {
        "source_person": prepared_source.SourcePersonObject(),
        "source_location": prepared_source.SourceLocationObject(),
        "source_care_site": prepared_source.SourceCareSiteObject(),
        "source_encounter": prepared_source.SourceEncounterObject(),
        "source_observation_period": prepared_source.SourceObservationPeriodObject(),
        "source_encounter_detail": prepared_source.SourceEncounterDetailObject(),
        "source_payer": prepared_source.SourcePayerObject(),
        "source_condition": prepared_source.SourceConditionObject(),
        "source_procedure": prepared_source.SourceProcedureObject(),
        "source_medication": prepared_source.SourceMedicationObject(),
        "source_result": prepared_source.SourceResultObject(),
        "source_person_map": prepared_source.SourcePersonMapObject(),
        "source_encounter_map": prepared_source.SourceEncounterMapObject(),
        "source_device": prepared_source.SourceDeviceObject(),
        "source_provider": prepared_source.SourceProviderObject(),
        "source_note": prepared_source.SourceNoteObject(),
        "source_relationship": prepared_source.SourceRelationshipObject(),
        "source_note_nlp": prepared_source.SourceNoteNLPObject()
    }

    # Tables that are staged empty, rather than failing, when their CSV file is missing
    optional_tables = ["source_note_nlp"]

    if "staging_table_uppercase_file_name" in config:
        staging_table_uppercase_file_name = config["staging_table_uppercase_file_name"]
    else:
        staging_table_uppercase_file_name = False

    prepared_source_tables_to_exclude = config["prepared_source_tables_to_exclude"]
    prepared_source_csv_table_path = config["prepared_source_csv_table_path"]
    staging_base_path = config["prepared_source_table_path"]
    prepared_source_csv_extension = config["prepared_source_csv_extension"]
    staging_table_prefix = config["staging_table_prefix"]

    source_tables = {}
    for table in prepared_source_map:
        if table not in prepared_source_tables_to_exclude:
            if staging_table_uppercase_file_name:
                source_table = staging_table_prefix + table.upper()
            else:
                source_table = staging_table_prefix + table
            source_tables[table] = source_table

    required_source_tables = {t: source_tables[t] for t in source_tables if t not in optional_tables}
    loaded_tables_dict = mapping_utilities.load_csv_to_sparc_df_dict(spark, required_source_tables, "csv", prepared_source_csv_table_path, prepared_source_csv_extension,
                                                                     is_string_column=is_prepared_source_text_column)

    for table in optional_tables:
        if table in source_tables:
            try:
                loaded_tables_dict.update(mapping_utilities.load_csv_to_sparc_df_dict(spark, {table: source_tables[table]}, "csv",
                                                                                    prepared_source_csv_table_path, prepared_source_csv_extension,
                                                                                    is_string_column=is_prepared_source_text_column))
            except AnalysisException:
                logging.info(f"No CSV file for optional table '{table}'; staging it empty")
                prepared_source_tables_to_exclude = prepared_source_tables_to_exclude + [table]

    for table in prepared_source_tables_to_exclude:
        loaded_tables_dict[table] = mapping_utilities.create_empty_table_from_table_object(spark, prepared_source_map[table])

    # The user's own mappings for drug codes the vocabulary does not resolve, if the config names a file
    user_drug_code_mappings_file = config.get("user_drug_code_mappings_file")
    if user_drug_code_mappings_file and "source_medication" not in prepared_source_tables_to_exclude:
        mapping_rows = mapping_utilities.read_user_drug_code_mappings(user_drug_code_mappings_file)
        loaded_tables_dict["source_medication"] = mapping_utilities.apply_user_drug_code_mappings(
            spark, loaded_tables_dict["source_medication"], mapping_rows)
        n_mapped = loaded_tables_dict["source_medication"].join(
            spark.createDataFrame([(r["s_drug_code"], r["s_drug_code_type_oid"]) for r in mapping_rows],
                                  "s_drug_code string, s_drug_code_type_oid string"),
            on=["s_drug_code", "s_drug_code_type_oid"], how="left_semi").count() if mapping_rows else 0
        logging.info(f"Applied {len(mapping_rows)} drug code mapping(s) from '{user_drug_code_mappings_file}' "
                     f"to {n_mapped} source_medication row(s)")

    export_tables_dict = {}
    for table in loaded_tables_dict:
        if table not in prepared_source_tables_to_exclude:
            export_tables_dict[table] = mapping_utilities.column_names_to_align_to(mapping_utilities.distinct_and_add_row_id(loaded_tables_dict[table]), prepared_source_map[table],
                include_unmatched_columns=True)
        else:
            export_tables_dict[table] = mapping_utilities.distinct_and_add_row_id(loaded_tables_dict[table])

    mapping_utilities.export_sdf_dict_to_parquet(export_tables_dict, staging_base_path)


if __name__ == "__main__":

    arg_parser_obj = argparse.ArgumentParser(description="Stage CSV files that confirm to the PreparedSource format for mapping to OHDSI")
    arg_parser_obj.add_argument("-c", "--config-json-file-name", dest="config_json_file_name", default="./config.json")
    arg_parser_obj.add_argument("-l", "--run-local", dest="run_local", default=False, action="store_true")
    arg_parser_obj.add_argument("--spark-config", dest="spark_config_file_name", default=None)

    arg_obj = arg_parser_obj.parse_args()
    RUN_LOCAL = arg_obj.run_local

    if arg_obj.spark_config_file_name is not None:
        with open(arg_obj.spark_config_file_name, "r") as f:
            extra_spark_configs = json.load(f)
    else:
        extra_spark_configs = {}

    sconf = SparkConf()
    default_spark_conf_dict = {
        "spark.driver.extraJavaOptions": "-Duser.timezone=GMT",
        "spark.executor.extraJavaOptions": "-Duser.timezone=GMT",
        "spark.sql.session.timeZone": "UTC",
    }

    if RUN_LOCAL:
        default_spark_conf_dict["spark.driver.memory"] =  "16g"
    else:
        pass

    for key in extra_spark_configs:
        if key in default_spark_conf_dict:
            if key == "spark.driver.extraJavaOptions":
                default_spark_conf_dict[key] += f" {extra_spark_configs[key]}"
            elif key == "spark.executor.extraJavaOptions":
                default_spark_conf_dict[key] += f" {extra_spark_configs[key]}"
            else:
                default_spark_conf_dict[key] = extra_spark_configs[key]
        else:
            default_spark_conf_dict[key] = extra_spark_configs[key]

    print("Spark Configuration:")
    pprint.pprint(default_spark_conf_dict)

    for key in default_spark_conf_dict:
        sconf.set(key, default_spark_conf_dict[key])

    if RUN_LOCAL:
        sconf.setMaster("local[*]")

    spark = SparkSession.builder.config(conf=sconf).appName("StageStreamlinedPreparedSource").getOrCreate()

    with open(arg_obj.config_json_file_name, mode="r") as f:
        config = json.load(f)

    main(config, spark)