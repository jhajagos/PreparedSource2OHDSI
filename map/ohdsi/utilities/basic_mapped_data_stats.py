from pyspark.sql import SparkSession
from pyspark import SparkConf
import preparedsource2ohdsi.mapping_utilities as mu
import json
import argparse
import pprint
import pandas as pd
import datetime
import pathlib
import os
import time

pd.set_option('display.max_columns', None)
pd.set_option('display.expand_frame_repr', False)
pd.set_option('max_colwidth', None)

def main(spark, tbs, extended_queries, output_csv_files, output_base_directory):

    catalog = mu.attach_catalog_dict(spark, tbs)

    statistics_queries = {"count_people": "select count(distinct person_id) as n, count(*) as n_r from person",
                          "count_visits": "with pc as (select count(distinct person_id) as p_n from person) select t.*, pc.* from  pc cross join (select count(distinct person_id) as n, count(*) as n_r, count(distinct visit_occurrence_id) as n_visit_occurrence_id from visit_occurrence) t",
                          "count_deaths": "with pc as (select count(distinct person_id) as p_n from person) select t.*, pc.* from pc cross join (select count(distinct person_id) as n, count(*) as n_r from death) t",
                          "count_observation_periods": "with pc as (select count(distinct person_id) as p_n from person) select t.*, pc.* from pc cross join  (select count(distinct person_id) as n, count(*) as n_r, count(distinct observation_period_id) as n_observation_period_id from observation_period) t",

                          "count_gender": "with pc as (select count(distinct person_id) as p_n from person) select t.*, pc.* from  pc cross join (select count(distinct person_id) as n, count(*) as n_r, concept_name as gender_concept_name from person p join concept c on p.gender_concept_id = c.concept_id group by gender_concept_id, concept_name) t order by n_r desc",
                          "count_race": "with pc as (select count(distinct person_id) as p_n from person) select t.*, pc.* from pc cross join (select count(distinct person_id) as n, count(*) as n_r, concept_name as race_concept_name from person p join concept c on  p.race_concept_id = c.concept_id group by race_concept_id, concept_name) t order by n_r desc",
                          "count_ethnicity": "with pc as (select count(distinct person_id) as p_n from person) select t.*, pc.* from pc cross join (select count(distinct person_id) as n, count(*) as n_r, concept_name as ethnicity_concept_name from person p join concept c on  p.ethnicity_concept_id = c.concept_id group by ethnicity_concept_id, concept_name) t order by n_r desc",

                          "count_conditions": "with pc as (select count(distinct person_id) as p_n from person) select t.*, pc.* from  pc cross join (select count(distinct person_id) as n, count(distinct visit_occurrence_id) as n_visits, count(*) as n_r,  count(distinct condition_occurrence_id) as n_condition_occurrence_id from condition_occurrence) t",
                          "count_procedures": "with pc as (select count(distinct person_id) as p_n from person) select t.*, pc.* from  pc cross join (select count(distinct person_id) as n,  count(distinct visit_occurrence_id) as n_visits, count(*) as n_r, count(distinct procedure_occurrence_id) as n_procedure_occurrence_id  from procedure_occurrence) t",

                          "count_measurements": "with pc as (select count(distinct person_id) as p_n from person) select t.*, pc.* from  pc cross join (select count(distinct person_id) as n, count(distinct visit_occurrence_id) as n_visits, count(*) as n_r, count(distinct measurement_id) as n_measurement_id from measurement) t",
                          "count_observations": "with pc as (select count(distinct person_id) as p_n from person) select t.*, pc.* from  pc cross join (select count(distinct person_id) as n, count(distinct visit_occurrence_id) as n_visits, count(*) as n_r, count(distinct observation_id) as n_observation_id from observation) t",

                          "count_drugs": "with pc as (select count(distinct person_id) as p_n from person) select t.*, pc.* from  pc cross join (select count(distinct person_id) as n, count(distinct visit_occurrence_id) as n_visits, count(*) as n_r, count(distinct drug_exposure_id) as n_drug_expousure_id from drug_exposure) t",
                          "count_devices": "with pc as (select count(distinct person_id) as p_n from person) select t.*, pc.* from  pc cross join (select count(distinct person_id) as n, count(distinct visit_occurrence_id) as n_visits, count(*) as n_r, count(distinct device_exposure_id) as d_device_exposure_id from device_exposure) t",

                          "count_payers": "with pc as (select count(distinct person_id) as p_n from person) select t.*, pc.* from  pc cross join (select count(distinct person_id) as n, count(*) as n_r, count(distinct payer_plan_period_id)  as n_payer_plan_period_id from payer_plan_period) t",

                          "count_notes": "with pc as (select count(distinct person_id) as p_n from person) select t.*, pc.* from  pc cross join (select count(distinct person_id) as n, count(distinct visit_occurrence_id) as n_visits, count(*) as n_r, count(distinct note_class_concept_id)  as n_note_class_concept_id from note) t",

                          "count_visit_concepts_count": "select count(distinct person_id) as n, count(*) as n_r, visit_concept_id, c.concept_name as visit_concept_name from visit_occurrence vo join concept c on vo.visit_concept_id = c.concept_id group by visit_concept_id, c.concept_name order by count(*) desc",

                          "condition_concepts_count": "select count(distinct person_id) as n, count(*) as n_r, condition_concept_id, c.concept_name as condition_concept_name from condition_occurrence co join concept c on c.concept_id = co.condition_concept_id group by condition_concept_id, c.concept_name order by count(*) desc",

                          "procedure_concepts_count": "select count(distinct person_id) as n, count(*) as n_r, procedure_concept_id, c.concept_name as procedure_concept_name from procedure_occurrence po join concept c on c.concept_id = po.procedure_concept_id group by procedure_concept_id, c.concept_name order by count(*) desc",

                          "drug_concepts_count": "select count(distinct person_id) as n, count(*) as n_r, drug_concept_id, c.concept_name from drug_exposure de join concept c on c.concept_id = de.drug_concept_id group by drug_concept_id, c.concept_name order by count(*) desc",

                          "source_drug_concepts_count": "select count(*) as n_r, count(distinct person_id) as n, drug_source_concept_id, c1.concept_name, c1.concept_code, c1.vocabulary_id,  c1.concept_class_id from drug_exposure de join concept c1 on de.drug_source_concept_id = c1.concept_id group by drug_source_concept_id, c1.concept_name, c1.concept_code, c1.vocabulary_id, c1.concept_class_id order by count(*) desc",

                          "measurement_concepts_count": "select count(distinct person_id) as n, count(*) as n_r, measurement_concept_id, c.concept_name as measurement_concept_name, "
                                                        "min(value_as_number) as min_value_as_number, max(value_as_number) as max_value_as_number, c2.concept_code as unit_concept_code, "
                                                        " min(measurement_date) as min_measurement_date, max(measurement_date) as max_measurement_date, percentile(value_as_number, 0.05) as p05, percentile(value_as_number, 0.25) as p25, "
                                                         "percentile(value_as_number, 0.5) as p50, percentile(value_as_number, 0.75) as p75, percentile(value_as_number, 0.95) as p95, "
                                                         "avg(value_as_number) as mean_value_as_number, stddev(value_as_number) as stddev_value_as_number "
                                                        "from measurement m join concept c on c.concept_id = m.measurement_concept_id  "
                                                        "left outer join concept c2 on c2.concept_id = m.unit_concept_id group by measurement_concept_id, c.concept_name, c2.concept_code order by count(1) desc",

                          "observation_concepts_count": "select count(distinct person_id) as n, count(*) as n_r, observation_concept_id, concept_name from observation o join concept c on o.observation_concept_id = c.concept_id group by concept_name, observation_concept_id order by count(*) desc",

                          "device_concepts_count": "select count(distinct person_id) as n, count(*) as n_r, device_concept_id, c.concept_name from device_exposure de join concept c on c.concept_id = de.device_concept_id group by device_concept_id, c.concept_name order by count(*) desc",

                          "payer_concepts_count": "select count(distinct person_id) as n, count(*) as n_r, payer_concept_id, c.concept_name from payer_plan_period pp join concept c on c.concept_id = pp.payer_concept_id group by payer_concept_id, c.concept_name order by count(*) desc",

                          "note_concepts_count": "select count(*) as n_r, count(distinct person_id) as n, note_class_concept_id, c1.concept_name from note n join concept c1 on n.note_class_concept_id = c1.concept_id group by note_class_concept_id, c1.concept_name order by count(*) desc",

                          # note_nlp has no person_id: annotations are attributed to a person through their note
                          "count_note_nlp": "with pc as (select count(distinct person_id) as p_n from person), "
                                            "nlp as (select a.*, n.person_id from note_nlp a left outer join note n on a.note_id = n.note_id), "
                                            "per_person as (select person_id, count(*) as n_r_person from nlp where person_id is not null group by person_id) "
                                            "select t.*, pp.*, pc.* from pc cross join "
                                            "(select count(distinct person_id) as n, count(distinct note_id) as n_notes, count(*) as n_r, "
                                            "count(distinct case when note_nlp_concept_id > 0 then note_nlp_concept_id end) as n_note_nlp_concept_id, "
                                            "coalesce(sum(case when note_nlp_concept_id is null or note_nlp_concept_id = 0 then 1 else 0 end), 0) as n_r_unmapped, "
                                            "coalesce(sum(case when person_id is null then 1 else 0 end), 0) as n_r_without_note, "
                                            "(select count(*) from note) as n_notes_total from nlp) t cross join "
                                            "(select min(n_r_person) as min_per_person, percentile(n_r_person, 0.25) as p25_per_person, "
                                            "percentile(n_r_person, 0.5) as p50_per_person, percentile(n_r_person, 0.75) as p75_per_person, "
                                            "max(n_r_person) as max_per_person, avg(n_r_person) as mean_per_person from per_person) pp",

                          "note_nlp_per_person": "with per_person as (select n.person_id, count(*) as n_r_person from note_nlp a join note n on a.note_id = n.note_id group by n.person_id) "
                                                 "select count(*) as n, sum(n_r_person) as n_r, bucket_order, bucket from "
                                                 "(select n_r_person, case when n_r_person = 1 then 1 when n_r_person <= 5 then 2 when n_r_person <= 10 then 3 "
                                                 "when n_r_person <= 25 then 4 when n_r_person <= 50 then 5 when n_r_person <= 100 then 6 else 7 end as bucket_order, "
                                                 "case when n_r_person = 1 then '1' when n_r_person <= 5 then '2-5' when n_r_person <= 10 then '6-10' "
                                                 "when n_r_person <= 25 then '11-25' when n_r_person <= 50 then '26-50' when n_r_person <= 100 then '51-100' else '>100' end as bucket "
                                                 "from per_person) t group by bucket_order, bucket order by bucket_order",

                          "note_nlp_concepts_count": "select count(*) as n_r, count(distinct n.person_id) as n, count(distinct a.note_id) as n_notes, a.note_nlp_concept_id, c.concept_name, c.domain_id, "
                                                     "sum(case when a.term_exists = 'N' then 1 else 0 end) as n_r_absent, "
                                                     "sum(case when a.term_temporal = 'past' then 1 else 0 end) as n_r_past "
                                                     "from note_nlp a join note n on a.note_id = n.note_id left outer join concept c on c.concept_id = a.note_nlp_concept_id "
                                                     "group by a.note_nlp_concept_id, c.concept_name, c.domain_id order by count(distinct n.person_id) desc, count(*) desc",

                          "note_nlp_term_counts": "select count(*) as n_r, count(distinct n.person_id) as n, a.term_exists, a.term_temporal, a.term_modifiers, a.nlp_system "
                                                  "from note_nlp a join note n on a.note_id = n.note_id "
                                                  "group by a.term_exists, a.term_temporal, a.term_modifiers, a.nlp_system order by count(*) desc",

                          # How each source_result row reached the CDM: by its concept's domain, by h_domain_fallback
                          # (concept_id 0), or not at all ('not mapped' also counts rows dropped for having no person)
                          "result_domain_routing_summary": "with r as (select g_id, s_person_id, s_code, s_code_type, s_name from source_result where i_exclude is null or cast(i_exclude as string) != '1'), "
                                 "t as (select s_g_id, measurement_concept_id as concept_id, 'Measurement' as cdm_table from measurement where g_source_table_name = 'source_result' "
                                 "union all select s_g_id, observation_concept_id as concept_id, 'Observation' as cdm_table from observation where g_source_table_name = 'source_result'), "
                                 "rt as (select r.*, t.cdm_table, case when t.s_g_id is null then 'not mapped' when t.concept_id > 0 then 'concept domain' else 'domain fallback' end as routing "
                                 "from r left outer join t on t.s_g_id = r.g_id) "
                                 "select routing, cdm_table, count(*) as n_r, count(distinct s_person_id) as n, count(distinct s_code) as n_codes "
                                 "from rt group by routing, cdm_table order by routing, cdm_table",

                          "result_domain_routing": "with r as (select g_id, s_person_id, s_code, s_code_type, s_name from source_result where i_exclude is null or cast(i_exclude as string) != '1'), "
                                 "t as (select s_g_id, measurement_concept_id as concept_id, 'Measurement' as cdm_table from measurement where g_source_table_name = 'source_result' "
                                 "union all select s_g_id, observation_concept_id as concept_id, 'Observation' as cdm_table from observation where g_source_table_name = 'source_result'), "
                                 "rt as (select r.*, t.cdm_table, case when t.s_g_id is null then 'not mapped' when t.concept_id > 0 then 'concept domain' else 'domain fallback' end as routing "
                                 "from r left outer join t on t.s_g_id = r.g_id) "
                                 "select routing, cdm_table, s_code, s_code_type, s_name, count(*) as n_r, count(distinct s_person_id) as n "
                                 "from rt where routing != 'concept domain' "
                                 "group by routing, cdm_table, s_code, s_code_type, s_name order by routing, count(*) desc",

                          "locations_count": "select count(*) as n_r, count(distinct location_id)  as n_location_id from location",

                          "provider_count": "select count(*) as n_r, count(distinct provider_id) as n_provider_id from provider",

                          "provider_specialty_counts": "select count(*) as n_r, c1.concept_id, c1.concept_name from provider p join concept c1 on p.specialty_concept_id = c1.concept_id group by c1.concept_id, c1.concept_name order by count(*) desc",

                          "top_locations": "select count(*) as n_r, state, county, city  from location group by state, county, city order by count(*) desc",

                          "care_site_count": "select count(*) as n_r, count(distinct care_site_id) as n_care_site_id from care_site",

                          "top_care_sites": "select count(distinct person_id) as n, count(*) as n_r, vo.care_site_id, cs.care_site_name from visit_occurrence vo join care_site cs on vo.care_site_id = cs.care_site_id group by vo.care_site_id, cs.care_site_name order by count(*) desc",

                          "top_care_sites_from_visit_details": "select count(distinct person_id) as n, count(*) as n_r, count(distinct visit_occurrence_id) as n_visit, vd.care_site_id, cs.care_site_name from visit_detail vd join care_site cs on vd.care_site_id = cs.care_site_id group by vd.care_site_id, cs.care_site_name order by count(*) desc",

                          "fact_relationships_count": "select count(*) as n_r, domain_concept_id_1, c1.concept_name as domain_concept_name_1, domain_concept_id_2, c2.concept_name as domain_concept_name_2, relationship_concept_id, c3.concept_name as relationship_concept_name from fact_relationship fr join concept c1 on c1.concept_id = domain_concept_id_1 join concept c2 on c2.concept_id = domain_concept_id_2 join concept c3 on relationship_concept_id = c3.concept_id group by  domain_concept_id_1, c1.concept_name, domain_concept_id_2, c2.concept_name, relationship_concept_id, c3.concept_name order by count(*) desc",

                          "cdm_source": "select * from cdm_source"
                          }

    # More detailed queries
    extended_queries_to_run = {
        "yearly_visit_counts": "select count(1) as n_r, count(distinct person_id) as n, count(distinct visit_occurrence_id) as n_visits, visit_year from (select  person_id, visit_occurrence_id, extract(year from visit_start_date) as visit_year from visit_occurrence) t group by visit_year order by visit_year desc",
        "yearly_condition_counts": "select count(distinct person_id) as n, count(distinct visit_occurrence_id) as n_visits, count(1) as n_r, condition_year from (select  person_id, visit_occurrence_id, extract(year from condition_start_date) as condition_year from condition_occurrence) t group by condition_year order by condition_year desc",
        "yearly_procedure_counts": "select count(distinct person_id) as n, count(distinct visit_occurrence_id) as n_visits, count(1) as n_r, procedure_year from (select  person_id, visit_occurrence_id, extract(year from procedure_date) as procedure_year from procedure_occurrence) t group by procedure_year order by procedure_year desc",
        "yearly_drug_counts": "select count(distinct person_id) as n, count(distinct visit_occurrence_id) as n_visits, count(1) as n_r, drug_year from (select  person_id, visit_occurrence_id, extract(year from drug_exposure_start_date) as drug_year from drug_exposure) t group by drug_year order by drug_year desc",
        "yearly_observation_counts": "select count(distinct person_id) as n, count(distinct visit_occurrence_id) as n_visits, count(1) as n_r, t.observation_year from (select  person_id, visit_occurrence_id, extract(year from observation_date) as observation_year from observation) t group by observation_year order by observation_year desc",
        "yearly_measurement_counts": "select count(distinct person_id) as n, count(distinct visit_occurrence_id) as n_visits, count(1) as n_r, t.measurement_year from (select  person_id, visit_occurrence_id, extract(year from measurement_date) as measurement_year from measurement) t group by measurement_year order by measurement_year desc",
        "yearly_device_counts": "select count(distinct person_id) as n, count(distinct visit_occurrence_id) as n_visits, count(1) as n_r, device_year from (select  person_id, visit_occurrence_id, extract(year from device_exposure_start_date) as device_year from device_exposure) t group by device_year order by device_year desc",
        "yearly_note_counts": "select count(distinct person_id) as n, count(distinct visit_occurrence_id) as n_visits, count(1) as n_r, note_year from (select  person_id, visit_occurrence_id, extract(year from note_date) as note_year from note) t group by note_year order by note_year desc",
        "unmapped_visit_types": "select count(*) as n_r, count(distinct person_id) as n, visit_source_value, visit_concept_id, c1.concept_name, min(visit_start_date) as min_visit_start_date, max(visit_start_date) as max_visit_start_date, g_source_system from visit_occurrence vo join concept c1 on vo.visit_concept_id = c1.concept_id where vo.visit_concept_id = 0 group by visit_source_value, visit_concept_id, c1.concept_name, g_source_system order by count(*) desc",
        "measurement_units_ranges": "select t.*, 1 - n_r_no_units / n_r, 1 - n_r_no_high_low / n_r from (select count(*) as n_r, count(distinct m.person_id), c1.concept_name, c1.concept_id, sum(case when unit_concept_id is null or unit_concept_id = 0 then 1 else 0 end) as n_r_no_units, sum(case when range_high is null and range_low is null then 1 else 0 end) as n_r_no_high_low, avg(value_as_number) as mean_value_as_number, stddev(value_as_number) as stddev_value_as_number from measurement m join concept c1 on c1.concept_id = m.measurement_concept_id group by c1.concept_id, c1.concept_name) t order by n_r desc",
        "measurement_units_ranges_by_source": "select t.*, 1 - n_r_no_units / n_r, 1 - n_r_no_high_low / n_r from (select count(*) as n_r, count(distinct m.person_id), c1.concept_name, c1.concept_id, g_source_system, sum(case when unit_concept_id is null or unit_concept_id = 0 then 1 else 0 end) as n_r_no_units, sum(case when range_high is null and range_low is null then 1 else 0 end) as n_r_no_high_low from measurement m join concept c1 on c1.concept_id = m.measurement_concept_id group by c1.concept_id, c1.concept_name, g_source_system) t order by n_r desc",
        "drugs_not_mapped_to_standard_concepts": "select t.*, c1.concept_code, c1.vocabulary_id, c1.concept_class_id, c1.concept_name from (select drug_source_value, drug_source_concept_id, count(*) as n_r, count(distinct person_id) as n from drug_exposure where drug_concept_id = 0 group by drug_source_value,drug_source_concept_id) t join concept c1 on c1.concept_id = t.drug_source_concept_id order by n_r desc",
        "drug_not_mapped_to_concept_ids": "select drug_source_value, count(*) as n_r, count(distinct person_id) as n from drug_exposure de where drug_source_concept_id = 0 group by drug_source_value order by count(*) desc",

        "drug_types_counts": "select count(*) as n_r, count(distinct person_id) as n, drug_type_concept_id, c1.concept_name from drug_exposure de left outer join concept c1 on c1.concept_id = de.drug_type_concept_id group by drug_type_concept_id, c1.concept_name order by count(*) desc",
        "drug_types_source_system_counts": "select count(*) as n_r, count(distinct person_id) as n, drug_type_concept_id, c1.concept_name, g_source_system, min(drug_exposure_start_date) as min_date, max(coalesce(drug_exposure_end_date, drug_exposure_start_date)) as max_date from drug_exposure de left outer join concept c1 on c1.concept_id = de.drug_type_concept_id group by drug_type_concept_id, c1.concept_name, g_source_system order by count(*) desc",

        "drug_source_code_type": "select count(*) as n_r, count(distinct person_id) as n, drug_source_concept_id, c1.concept_name, c1.concept_code, c1.vocabulary_id,  c1.concept_class_id, de.drug_type_concept_id, c2.concept_name as drug_type_concept_name from drug_exposure de join concept c1 on de.drug_source_concept_id = c1.concept_id join concept c2 on c2.concept_id = de.drug_type_concept_id group by drug_source_concept_id, c1.concept_name, c1.concept_code, c1.vocabulary_id, c1.concept_class_id, de.drug_type_concept_id, c2.concept_name order by count(*) desc",

        "drug_source_code_source_system": "select count(*) as n_r, count(distinct person_id) as n, drug_source_concept_id, c1.concept_name, c1.concept_code, c1.vocabulary_id,  c1.concept_class_id, g_source_system from drug_exposure de join concept c1 on de.drug_source_concept_id = c1.concept_id join concept c2 on c2.concept_id = de.drug_type_concept_id group by drug_source_concept_id, c1.concept_name, c1.concept_code, c1.vocabulary_id, c1.concept_class_id, g_source_system order by count(*) desc",

        "drug_source_code_type_source_system": "select count(*) as n_r, count(distinct person_id) as n, drug_source_concept_id, c1.concept_name, c1.concept_code, c1.vocabulary_id,  c1.concept_class_id, de.drug_type_concept_id, c2.concept_name as drug_type_concept_name, g_source_system from drug_exposure de join concept c1 on de.drug_source_concept_id = c1.concept_id join concept c2 on c2.concept_id = de.drug_type_concept_id group by drug_source_concept_id, c1.concept_name, c1.concept_code, c1.vocabulary_id, c1.concept_class_id, de.drug_type_concept_id, c2.concept_name, g_source_system order by count(*) desc",

        "condition_types_counts": "select count(*) as n_r, count(distinct person_id) as n, condition_type_concept_id, c1.concept_name from condition_occurrence co join concept c1 on c1.concept_id = co.condition_type_concept_id group by condition_type_concept_id, c1.concept_name order by count(*) desc",
        "condition_types_source_system_counts": "select count(*) as n_r, count(distinct person_id) as n, condition_type_concept_id, c1.concept_name, g_source_system, min(condition_start_date) as min_date,  max(coalesce(condition_end_date, condition_start_date)) as max_date from condition_occurrence co join concept c1 on c1.concept_id = co.condition_type_concept_id group by condition_type_concept_id, c1.concept_name, g_source_system order by count(*) desc",

        "procedure_types_counts": "select count(*) as n_r, count(distinct person_id) as n, procedure_type_concept_id, c1.concept_name from procedure_occurrence po join concept c1 on procedure_type_concept_id = c1.concept_id group by procedure_type_concept_id, c1.concept_name order by count(*) desc",
        "procedure_types_source_system_counts": "select count(*) as n_r, count(distinct person_id) as n, procedure_type_concept_id, c1.concept_name, g_source_system, min(procedure_date) as min_date, max(coalesce(procedure_end_date, procedure_date)) as end_date from procedure_occurrence po join concept c1 on procedure_type_concept_id = c1.concept_id group by procedure_type_concept_id, c1.concept_name, g_source_system order by count(*) desc",

        "device_types_counts": "select count(*) as n_r, count(distinct person_id) as n, device_type_concept_id, c1.concept_name from device_exposure de join concept c1 on c1.concept_id = de.device_type_concept_id group by device_type_concept_id, c1.concept_name order by count(*) desc",
        "device_types_source_system_counts": "select count(*) as n_r, count(distinct person_id) as n, device_type_concept_id, c1.concept_name, g_source_system, min(device_exposure_start_date) as min_date, max(coalesce(device_exposure_end_date,device_exposure_start_date)) as max_date from device_exposure de join concept c1 on c1.concept_id = de.device_type_concept_id group by device_type_concept_id, c1.concept_name, g_source_system order by count(*) desc",

        "measurement_types_counts": "select count(*) as n_r, count(distinct person_id) as n, measurement_type_concept_id, c1.concept_name from measurement m join concept c1 on c1.concept_id = m.measurement_type_concept_id group by measurement_type_concept_id, c1.concept_name order by count(*) desc",
        "measurement_types_source_system_counts": "select count(*) as n_r, count(distinct person_id) as n, measurement_type_concept_id, c1.concept_name, g_source_system, min(measurement_date) as min_date, max(measurement_date) as max_date from measurement m join concept c1 on c1.concept_id = m.measurement_type_concept_id group by measurement_type_concept_id, c1.concept_name, g_source_system order by count(*) desc",

        "observation_types_counts": "select count(*) as n_r, count(distinct person_id) as n, observation_type_concept_id, c1.concept_name from observation o join concept c1 on c1.concept_id = o.observation_type_concept_id group by observation_type_concept_id, c1.concept_name order by count(*) desc",
        "observation_types_source_system_counts": "select count(*) as n_r, count(distinct person_id) as n, observation_type_concept_id, c1.concept_name, g_source_system, min(observation_date) as min_date, max(observation_date) as max_date from observation o join concept c1 on c1.concept_id = o.observation_type_concept_id group by observation_type_concept_id, c1.concept_name, g_source_system order by count(*) desc"

    }

    if extended_queries is True:
        extended_queries_to_run.update(statistics_queries)
        queries_to_run = extended_queries_to_run
    else:
        queries_to_run = statistics_queries


    timestamp = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")

    if output_csv_files is True:
        p_output_base_directory = pathlib.Path(output_base_directory)
        p_output_directory = p_output_base_directory / timestamp
        os.makedirs(p_output_directory, exist_ok=True)


    output_index = {}

    for tag in queries_to_run:
        print(f"{tag}:")
        query = queries_to_run[tag]
        print(query)
        start_time = time.time()
        q_df = spark.sql(query).toPandas()
        end_time = time.time()

        q_columns = q_df.columns
        if "p_n" in q_columns and "n" in q_columns:
            q_df["n / p_n"] = q_df["n"] / q_df["p_n"]

        if "n_r" in q_columns: # For total calculate fractions of records
            sum_n_r = q_df["n_r"].sum()
            q_df["n_r / sum_n_r"] = q_df["n_r"] / sum_n_r

        print(q_df)
        if "n_r" in q_columns:
            print("")
            print(f"sum_n_r = {sum_n_r}")

        print("")
        print(f"Total execution time: {end_time - start_time} seconds")

        if output_csv_files is True:
            p_output_file_name = p_output_directory / f"{tag}.csv"
            print(f"Writing output to CSV file: '{p_output_file_name}'")
            q_df.to_csv(p_output_file_name, index=False, header=True)
            output_index[tag] = str(p_output_file_name)
        print("")


    if output_csv_files is True:
        with open(p_output_base_directory / "output_index.json", "w") as f:
            json.dump(output_index, f, indent=4)

if __name__ == "__main__":

    arg_parser_obj = argparse.ArgumentParser(description="Stage CSV files that confirm to the PreparedSource format for mapping to OHDSI")
    arg_parser_obj.add_argument("-c", "--config-json-file-name", dest="config_json_file_name", default="/root/config/prepared_source_to_ohdsi_config.json.generated.parquet.json")
    arg_parser_obj.add_argument("-l", "--run-local", dest="run_local", default=False, action="store_true")
    arg_parser_obj.add_argument("--extended-queries", dest="extended_queries", default=False, action="store_true")
    arg_parser_obj.add_argument("--output-csv-files", dest="output_csv_files", default=False, action="store_true", help="Output CSV files for each query")
    arg_parser_obj.add_argument("--output-base-directory", dest="output_base_directory", default="./", help="Base directory for outputting CSV files. Will create a timestamped directory")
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

    spark = SparkSession.builder.config(conf=sconf).appName("BasicStatistics").getOrCreate()

    with open(arg_obj.config_json_file_name) as f:
        config = json.load(f)

    main(spark, config, extended_queries=arg_obj.extended_queries, output_csv_files=arg_obj.output_csv_files, output_base_directory=arg_obj.output_base_directory)