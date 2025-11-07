--Register piggybankjar for storing
REGISTER '/opt/pig/contrib/piggybank/java/piggybank.jar';

--Drop saved data when rerunning script
fs -mkdir -p /lab/2025-csc-1109/CleanOutputs/
fs -rm -r -f /lab/2025-csc-1109/CleanOutputs/cleaned_schools
fs -rm -r -f /lab/2025-csc-1109/CleanOutputs/cleaned_shanghai
fs -rm -r -f /lab/2025-csc-1109/CleanOutputs/cleaned_cwur
fs -rm -r -f /lab/2025-csc-1109/CleanOutputs/cleaned_times

--Patricular values in 'university_name' or 'institution' had commas included in the string. Splitting the columns on ',' proved an issue, which I could not solve after multiples hours of research on regex and CSV storaging. I manually replaced ',' with '-' in the CSV files before reading in.

/*
    Process for cleaning schools:
    1 : Load in data using 'PigStorage()'.
    2: Remove header using a filter
    3. Replace any "" in the columns with ''
    4. Store into CleanOutputs

    Process for cleaning shanghai:
    1 : Load in data using 'PigStorage()'.
    2: Remove header using a filter
    3. Replace any "" in the columns with ''
    4. Any values in columns with NULL or '-' replace with 0.0
    5. Created avg_rank column, since the world_rank on some data was '200-301'.
    6. Store into CleanOutputs

    Process for cleaning shanghai:
    1 : Load in data using 'PigStorage()'.
    2: Remove header using a filter
    3. Replace any "" in the columns with ''
    4. Any values in columns with NULL or '-' replace with 0.0
    5. Created avg_rank column, since the world_rank on some data was '200-301'.
    6. Store into CleanOutputs

    Process for cleaning shanghai:
    1 : Load in data using 'PigStorage()'.
    2: Remove header using a filter
    3. Replace any "" in the columns with ''
    4. Any values in columns with NULL or '-' replace with 0.0
    5. Created avg_rank column, since the world_rank on some data was '200-301'.
    6. Store into CleanOutputs
*/


-- ==============================================================
-- 1. school_and_country.csv
-- ==============================================================
schools = LOAD '/lab/2025-csc-1109/Data2/school_and_country.csv' USING PigStorage(',')
          AS (school_name:chararray, country:chararray);

schools_f = FILTER schools BY school_name IS NOT NULL AND country IS NOT NULL;

schools_clean = FOREACH schools_f GENERATE
    TRIM(REPLACE(school_name,'"','')) AS school_name,
    TRIM(REPLACE(country,'"','')) AS country;

STORE schools_clean INTO '/lab/2025-csc-1109/CleanOutputs/cleaned_schools' USING PigStorage(',');

-- ==============================================================
-- 2. shanghai.csv
-- ==============================================================
shanghai = LOAD '/lab/2025-csc-1109/Data2/shanghai.csv' USING PigStorage(',')
    AS (world_rank:chararray, university_name:chararray, national_rank:chararray,
        total_score:chararray, alumni:chararray, award:chararray, hici:chararray,
        ns:chararray, pub:chararray, pcp:chararray, year:chararray);

shanghai_no_header = FILTER shanghai BY world_rank != 'world_rank';
shanghai_f = FILTER shanghai_no_header BY university_name IS NOT NULL AND TRIM(university_name) != '';

shanghai_clean = FOREACH shanghai_f GENERATE
    TRIM(REPLACE(world_rank,'"',''))  AS world_rank,
    TRIM(REPLACE(university_name,'"',''))  AS university_name,
    (total_score IS NULL OR TRIM(total_score)=='' ? 0.0 : (float)total_score) AS total_score,
    (alumni IS NULL OR TRIM(alumni)=='' ? 0.0 : (float)alumni) AS alumni,
    (award IS NULL OR TRIM(award)=='' ? 0.0 : (float)award) AS award,
    (hici IS NULL OR TRIM(hici)=='' ? 0.0 : (float)hici) AS hici,
    (ns IS NULL OR TRIM(ns)=='' ? 0.0 : (float)ns) AS ns,
    (pub IS NULL OR TRIM(pub)=='' ? 0.0 : (float)pub) AS pub,
    (pcp IS NULL OR TRIM(pcp)=='' ? 0.0 : (float)pcp) AS pcp,
    (year IS NULL OR TRIM(year)=='' ? 0 : (int)year) AS year,
    (world_rank MATCHES '.*-.*' ?
        ((float)( (int)TRIM((chararray)STRSPLIT(TRIM(world_rank),'-').$0) + 
        (int)TRIM((chararray)STRSPLIT(TRIM(world_rank),'-').$1) ) / 2.0F) :
        (float)TRIM(world_rank)) AS avg_rank: float;

STORE shanghai_clean INTO '/lab/2025-csc-1109/CleanOutputs/cleaned_shanghai' USING PigStorage(',');

-- ==============================================================
-- 3. cwur.csv
-- ==============================================================
cwur = LOAD '/lab/2025-csc-1109/Data2/cwur.csv'
    USING org.apache.pig.piggybank.storage.CSVExcelStorage(',', 'NO_MULTILINE', 'NOCHANGE')
    AS (world_rank:chararray, institution:chararray, country:chararray, national_rank:chararray,
        quality_of_education:chararray, alumni_employment:chararray, quality_of_faculty:chararray,
        publications:chararray, influence:chararray, citations:chararray, broad_impact:chararray,
        patents:chararray, score:chararray, year:chararray);

-- Remove header row
cwur_no_header = FILTER cwur BY world_rank != 'world_rank';

-- Remove rows with null institution or country
cwur_f = FILTER cwur_no_header BY institution IS NOT NULL AND country IS NOT NULL;

-- Clean and convert columns
cwur_clean = FOREACH cwur_f GENERATE
    (world_rank is null OR TRIM(world_rank) == '' ? 0 : (int)world_rank) AS world_rank,
    REPLACE(TRIM(institution), '"', '') AS institution,
    TRIM(country) AS country,
    (national_rank is null OR TRIM(national_rank) == '' ? 0 : (int)national_rank) AS national_rank,
    (quality_of_education is null OR TRIM(quality_of_education) == '' ? 0.0 : (float)quality_of_education) AS quality_of_education,
    (alumni_employment is null OR TRIM(alumni_employment) == '' ? 0.0 : (float)alumni_employment) AS alumni_employment,
    (quality_of_faculty is null OR TRIM(quality_of_faculty) == '' ? 0.0 : (float)quality_of_faculty) AS quality_of_faculty,
    (publications is null OR TRIM(publications) == '' ? 0.0 : (float)publications) AS publications,
    (influence is null OR TRIM(influence) == '' ? 0.0 : (float)influence) AS influence,
    (citations is null OR TRIM(citations) == '' ? 0.0 : (float)citations) AS citations,
    (broad_impact is null OR TRIM(broad_impact) == '' ? 0.0 : (float)broad_impact) AS broad_impact,
    (patents is null OR TRIM(patents) == '' ? 0.0 : (float)patents) AS patents,
    (score is null OR TRIM(score) == '' ? 0.0 : (float)score) AS score,
    (year is null OR TRIM(year) == '' ? 0 : (int)year) AS year;

STORE cwur_clean INTO '/lab/2025-csc-1109/CleanOutputs/cleaned_cwur'
    USING org.apache.pig.piggybank.storage.CSVExcelStorage();


-- ==========================
-- 4. times.csv
-- ==========================
times = LOAD '/lab/2025-csc-1109/Data/times.csv'
        USING org.apache.pig.piggybank.storage.CSVExcelStorage()
        AS (world_rank:chararray, university_name:chararray, country:chararray,teaching:chararray, 
            international:chararray, research:chararray, citations:chararray, income:chararray, 
            total_score:chararray, num_students:chararray, student_staff_ratio:chararray, international_students:chararray, 
            female_male_ration:chararray, year:chararray
        );

times_no_header = FILTER times BY world_rank != 'world_rank';
times_f = FILTER times_no_header BY university_name IS NOT NULL AND university_name != '';

times_clean = FOREACH times_f GENERATE
    (world_rank is null OR TRIM(world_rank) == '' ? 0 : (int)world_rank) AS world_rank,
    TRIM(university_name) AS university_name,
    (country IS NULL OR TRIM(country) == '' ? 'Unknown' : country) AS country,
    (teaching is null OR TRIM(teaching) == '' OR TRIM(teaching) == '-' ? 0.0 : (float)teaching) AS teaching,
    (international is null OR TRIM(international) == '' OR TRIM(international) == '-' ? 0.0 : (float)international) AS international,
    (research is null OR TRIM(research) == '' OR TRIM(research) == '-' ? 0.0 : (float)research) AS research,
    (citations is null OR TRIM(citations) == '' OR TRIM(citations) == '-' ? 0.0 : (float)citations) AS citations,
    (income is null OR TRIM(income) == '' OR TRIM(income) == '-' ? 0.0 : (float)income) AS income,
    (total_score is null OR TRIM(total_score) == '' OR TRIM(total_score) == '-' ? 0.0 : (float)total_score) AS total_score,
    (num_students is null OR TRIM(num_students) == '' OR TRIM(num_students) == '-' ? 0 : (int)REPLACE(TRIM(num_students), ',', '')) AS num_students,
    (international_students is null OR TRIM(international_students) == '' OR TRIM(international_students) == '-' ? 0 : 
    (int)REPLACE(TRIM(international_students), '%', '')) AS international_students,
    (year is null OR TRIM(year) == '' OR TRIM(year) == '-' ? 0 : (int)year) AS year,
    (world_rank MATCHES '.*-.*' ?
        ((float)((int)TRIM((chararray)STRSPLIT(TRIM(world_rank),'-').$0) + 
        (int)TRIM((chararray)STRSPLIT(TRIM(world_rank),'-').$1)) / 2.0F) :
        (float)TRIM(world_rank)) AS avg_rank: float;

STORE times_clean INTO '/lab/2025-csc-1109/CleanOutputs/cleaned_times' USING PigStorage(',');

