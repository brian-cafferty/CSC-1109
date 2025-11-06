fs -rm -f -r -R CleanOutputs/joined;
fs -rm -f -r -R CleanOutputs/unmatched;
fs -rm -r -f CleanOutputs/querying;
fs -rm -r -f CleanOutputs/cwur_avg_score;
fs -rm -r -f CleanOutputs/shanghai_country_joined;
fs -rm -r -f CleanOutputs/shanghai_avg_score;
fs -rm -r -f CleanOutputs/times_avg_score;
fs -rm -r -f CleanOutputs/shanghai_top100_per_year;
fs -rm -r -f CleanOutputs/querying;
fs -rm -r -f CleanOutputs/times_top100_per_year;
fs -rm -r -f CleanOutputs/top10_score_comparison;
fs -rm -r -f CleanOutputs/top3_universities_2005;
fs -rm -r -f CleanOutputs/top10_int_students;

cwur = LOAD 'CleanOutputs/cleaned_cwur/part-m-00000' USING org.apache.pig.piggybank.storage.CSVExcelStorage(',')
       AS (world_rank:int, institution:chararray, country:chararray, national_rank:int, quality_of_education:float,
       alumni_employment:float, quality_of_faculty:float, publications:float, influence:float, citations:float, broad_impact:float,
       patents:float, score:float, year:int);

school = LOAD 'CleanOutputs/cleaned_schools/part-m-00000' USING org.apache.pig.piggybank.storage.CSVExcelStorage(',')
         AS (school_name:chararray, country:chararray);

shanghai = LOAD 'CleanOutputs/cleaned_shanghai/part-m-00000' USING org.apache.pig.piggybank.storage.CSVExcelStorage(',')
           AS (world_rank:int, university_name:chararray, total_score:float, alumni:float, award:float, hici:float, ns:float,
           publications:float, pcp:float, year:float, avg_rank:float);

times = LOAD 'CleanOutputs/cleaned_times/part-m-00000' USING org.apache.pig.piggybank.storage.CSVExcelStorage(',')
        AS (world_rank:int, university_name:chararray, country:chararray, teaching:float, international:float, research:float,
        citations:float, income:float, total_score:float, num_students:int, international_students:chararray, year:int, avg_rank:float);


cwur_querying = FOREACH cwur GENERATE world_rank, institution, country, national_rank, quality_of_education, alumni_employment,
               quality_of_faculty, publications, influence, citations, broad_impact, patents, score, year;
STORE cwur_querying INTO 'CleanOutputs/querying' USING org.apache.pig.piggybank.storage.CSVExcelStorage(',');

times_querying = FOREACH times GENERATE world_rank, university_name, country, teaching, international, research,
               citations, income, (float)total_score AS total_score, num_students, international_students, year, avg_rank;
STORE times_querying INTO 'CleanOutputs/querying' USING org.apache.pig.piggybank.storage.CSVExcelStorage(',');



-----------------
-----Queries-----
-----------------

--- QUERY 1 ---
-- Top 10 universities by number of international students in times ratings --

grouped_cwur = GROUP cwur_querying BY country;

avg_scores = FOREACH grouped_cwur GENERATE 
                 group AS country,
                 AVG(cwur_querying.score) AS avg_score;

ordered_avg_scores_cwur = ORDER avg_scores BY avg_score DESC;

STORE ordered_avg_scores_cwur INTO 'CleanOutputs/cwur_avg_score'
USING org.apache.pig.piggybank.storage.CSVExcelStorage(',');
cwur_queried = LIMIT ordered_avg_scores_cwur 10;
DUMP cwur_queried;

--- QUERY 2 ---
--- Average university score for country in cwur ratings ---

times_int_students = FOREACH times_querying GENERATE
    university_name,
    ROUND(num_students * (float)REPLACE(TRIM(international_students), '%', '') / 100.0) AS num_international_students;

grouped_by_uni = GROUP times_int_students BY university_name;

uni_int_students = FOREACH grouped_by_uni GENERATE
    group AS university_name,
    MAX(times_int_students.num_international_students) AS max_int_students;

top_uni = LIMIT (ORDER uni_int_students BY max_int_students DESC) 10;

-- Step 5: Store and dump
STORE top_uni INTO 'CleanOutputs/top10_int_students' USING org.apache.pig.piggybank.storage.CSVExcelStorage(',');
DUMP top_uni;


--------------------------------------
--- SHANGHAI & School_Country JOIN ---
--------------------------------------

--joined = JOIN shanghai BY university_name, school BY school_name;

--shanghai_country = FOREACH joined GENERATE
--    shanghai::world_rank AS world_rank,
--    shanghai::university_name AS university_name,
--    school::country AS country,
--    shanghai::total_score AS total_score,
--    shanghai::avg_rank AS avg_rank,
--    (int)shanghai::year AS year;  -- ensure consistent type (int)

--STORE shanghai_country INTO 'CleanOutputs/shanghai_country_joined'
--USING org.apache.pig.piggybank.storage.CSVExcelStorage(',');



