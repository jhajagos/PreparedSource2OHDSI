## C-CDA and Healthkit CDA to Prepared Source Format to the OHDSI Common Data Model (CDM)

Most mappings of data to the OHDSI CDM focus on mapping a single institutions 
EHR (Electronic Health Record) data. In reality a person will see multiple providers across 
different health systems and the person's full data will not be captured in a single EHR system.

Most patient portals now support export of medical records to the C-CDA format. 
C-CDA is a templated version of the CDA (Clinical Document Architecture)
This code is designed to take a collection of C-CDAs (Consolidated Clinical 
Document Architecture) and map them to the Prepared Source Format (PSF). The code
also supports the extraction of vitals from Apple Health Kit CDA export.

This is a demonstration project for understanding the complexity of combining multiple 
data sources into a standardized CDM for analytics. I will be using this code to combine 
multiple C-CDAs and CDA to build a personal health record including multiple providers 
and high frequency heart beat data recorded from the Apple Watch.

## Building you own personal health record

### Create a directory

Create a directory on your machine were you will store downloaded C-CDA XML
documents. For this example we will assume the directory is 
`/home/user/phr_data/fml_documents`. I am using my initials here to indicate this 
is my personal record.

### EHRs C-CDAs

Most EHR portals allow the export of your medical record in a C-CDA XML format. 
The ability to export your health record is a requirement for EHR vendors in the
United States. The exporting of your record is usually hidden deep in the web
portal of your EHR. 

For example in Epic's MyChart you will need to navigate to the menu, scroll down
to "Sharing", select "Sharing Hub", and on the next page select "Anyone Else" and then
select "Download or send a snapshot". Then select the date range of visits you want
to export and click continue and then click download all. When your documents are ready 
to download you will get an email and can download a zip file.

Once downloaded you should decompress the file, navigate first to the 
`./IHE_XDM/` folder to the subdirectory, a directory with your name, and here you
should find several xml files which follow the format `DSC*.xml`. Copy the XML files
to the directory ``/home/user/phr_data/jgh_documents/`.

### For Apple HealthKit

On your iPhone open the Health App and in the upper right corner 
of the screen click your initials and scroll to the bottom and select 
"Export All Health Data". This action will generate a zip file which takes 
several minutes to generate. You can select deliver by email and send the record 
to  a person email account. Download the zip file, decompress the zip file, and
navigate to the directory `./apple_health_export/`. Copy the file `export_cda.xml`
to the directory `/home/user/phr_data/jgh_documents/`.

Readings extracted from this file get the OMOP type concept "Patient self-tested" (`OMOP5181830`,
concept_id 705183), which keeps them distinguishable from results that come from an EHR export in
the same directory.
The script recognizes the Apple Health export by its file name, `export_cda.xml`, or by the header Apple
Health writes: the title "Health Data Export" together with the document type LOINC 34109-9 ("Note"). The
header check lets you rename the file, for example to keep your name out of file names. Readings that the
Apple Health extractor takes from any other file are typed EHR (`OMOP4976890`).
Apple Health exports are cumulative, so keep only the latest one in the directory; with two, the
readings they share are counted twice.
The type comes from the `source_type` and `source_type_code` arguments of
`extract_source_result_apple_cda`. The vocabulary used for the mapping has to contain the concept;
without it the measurement type falls back to 0.

### Mapping to Prepared Source

The directory should `/home/user/phr_data/jgh_documents/` 

Navigate in the checked out code to  `~/github/PreparedSource2OHDSI/map/prepared_source/cda/`
in your system command terminal.

```bash
python ./cda_to_prepared_source_fragments.py -d /home/user/phr_data/jgh_documents/
```

In the output directory the following directories will be generated

```bash
ls
files/
ps_frags/
ps/
```
In the directory `./ps_frags` each XML files is converted to Prepared Source CSV file. The next step is to
combine these files into a single file.

```bash
python ./clean_combine_prepared_source_fragments.py -d /home/user/phr_data/jgh_documents/
```

A patient's documents often overlap: two exports from the same practice can hold the same lab results,
vital signs, conditions and notes. The combiner writes a row once when an earlier row, in file name
order, has the same values in every column except the ones that say where it came from (`s_source_system`,
`s_id` and `m_binary_file_name`); the row kept has the first document's provenance. Rows that differ in
anything else, such as the time, the value, the name or the reference range, are all kept.
C-CDA codes gender with HL7 v3 AdministrativeGender (`2.16.840.1.113883.5.1`) and race and ethnicity with
the CDC Race and Ethnicity code set (`2.16.840.1.113883.6.238`), which the OMOP vocabularies don't use.
`source_person` keeps these codes in its `s_` fields and puts the OMOP codes in its `m_` fields, which the
mapper uses first:

| Source code | `m_` code | OMOP concept |
|---|---|---|
| Gender `M`, `F` | `M`, `F` (`2.16.840.1.113883.12.1`) | 8507 MALE, 8532 FEMALE |
| Race `1002-5`, `2028-9`, `2054-5`, `2076-8`, `2106-3` | `1`–`5` (`ohdsi.race`) | 8657, 8515, 8516, 8557, 8527 |
| Ethnicity `2135-2`, `2186-5` | `Hispanic`, `Not Hispanic` (`ohdsi.ethnicity`) | 38003563, 38003564 |

Other codes, such as the detailed CDC race codes or gender `UN`, leave the `m_` fields empty and map to 0.
A medication entry with `negationInd="true"` is skipped: it says the medication was not taken, and with
a code of "drug or medication" it is how C-CDA writes "no known medications".

A measured value (`PQ`) of `00`, or any other run of two or more zeros, is written as an empty
`s_result_numeric`: some EHRs record it where no measurement was taken, and read as 0 it would be a
body temperature of 0 °F. The row keeps its code, time and unit.

### Reading from a read-only location, one folder per patient

Both scripts can leave the documents untouched, for example on a read-only mount of a cloud drive.
Give `-o` an output directory and everything (fragments, PDF notes extracted from the documents,
the combined prepared source) is written there instead of next to the XML files.

With `-r` each subdirectory of the root holding `*.xml` files is one patient:

```bash
python ./cda_to_prepared_source_fragments.py -r /mnt/gdrive/phr/ -o /home/user/phr_data/out/ --salt "my dataset"
python ./clean_combine_prepared_source_fragments.py -r /home/user/phr_data/out/
```

The first command writes each patient's output to `/home/user/phr_data/out/<patient folder>/output/`.
The second combines each patient, then writes all patients together to
`/home/user/phr_data/out/output/ps/`: one `source_person` and one `source_observation_period` row per
patient, and one row per care site, location and provider, shared between patients seen at the same place.
A patient folder may not be named `output`.

A single patient works the same way with `-d`:

```bash
python ./cda_to_prepared_source_fragments.py -d /mnt/gdrive/phr/jgh_documents/ -o /home/user/phr_data/jgh/
python ./clean_combine_prepared_source_fragments.py -d /home/user/phr_data/jgh/
```

`s_person_id` is a salted hash of the patient folder's name only, not of the path to it, so the same
patient keeps the same identifier wherever the documents are mounted. Use a different `--salt` for each
dataset. Identifiers made before this change hashed the path as typed, so they differ from new ones.

`s_encounter_id` is a hash of `s_person_id` and the encounter's id in the document (root and extension).
An encounter id is only unique within the system that issued it, and different patients' documents can
carry the same one; hashing it with the person keeps their visits apart. The same encounter mentioned in
several of one patient's documents keeps one id. The document's own id is kept in `s_id`.

### Mapping to OHDSI using the Docker container

```bash
cd ~/github/PreparedSource2OHDSI/map/prepared_source/csv/docker
docker build -t csv2ohdsi:latest ./
```

```bash
docker run -it --name ps2ohdsi --hostname ps2ohdsi \
-v /home/user/ohdsi/vocabulary/20240708:/data/ohdsi/vocabulary \
-v /home/user/phr_data/jgh_documents/output/ohdsi:/data/ohdsi/output \
-v /home/user/phr_data/jgh_documents/output/ps:/data/prepared_source/csv \
-v /home/user/phr_data/jgh_documents/output/ps:/data/prepared_source \
csv2ohdsi:latest /bin/bash 
```
