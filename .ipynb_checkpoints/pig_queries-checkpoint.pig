--Drop saved data when rerunning script
fs -rm -f -r -R CleanOutputs/joined;
fs -rm -r -f CleanOutputs/querying;
fs -rm -r -f CleanOutputs/cwur_avg_score;
fs -rm -r -f CleanOutputs/querying;
fs -rm -r -f CleanOutputs/top10_int_students;



--Read in all 4 files from Cleanoutputs.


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

---------------
--- Joining ---
---------------

/*
--Joined cwur and shanghai on uni name and year. This allows shanghai to now have countries related to its Universities.
*/
cwur_shanghai = JOIN cwur BY (LOWER(TRIM(institution)), year),
                      shanghai BY (LOWER(TRIM(university_name)), year);

--Joined the result with Times on year and uni name again
cwur_shanghai_times = JOIN cwur_shanghai BY (cwur::institution, cwur::year),
                           times BY (university_name, year);

-- Joined clean is cwur, shanghai and times combined. Joined clean reads in the columns we want from each of the individual datasets. Replace '%' in times:international_students with ''.
joined_clean = FOREACH cwur_shanghai_times GENERATE
    cwur::institution AS university_name, cwur::country AS country, cwur::score AS cwur_score, shanghai::total_score AS shanghai_score,
    times::total_score AS times_score, times::international AS international_index, times::num_students AS num_students,
    REPLACE(TRIM(times::international_students), '%', '') AS intl_students_pct, cwur::year AS year;

-- Store joined_clean in CleanOutputs/joined so it can be used in hive later also.
STORE joined_clean INTO 'CleanOutputs/joined' USING org.apache.pig.piggybank.storage.CSVExcelStorage(',');

-----------------
-----Queries-----
-----------------

--Dump allows us to see the output of the query in the command line, so we can screenshot it and test results.

--- QUERY 1 ---
--- Which country has the highest university score for country in cwur ratings ---
--See which countries, by grouping by country, has the overall highest average rating, by Centre for world university rankings.
grouped_cwur = GROUP cwur BY country;

avg_scores = FOREACH grouped_cwur GENERATE 
                 group AS country,
                 AVG(cwur.score) AS avg_score;

ordered_avg_scores_cwur = ORDER avg_scores BY avg_score DESC;

STORE ordered_avg_scores_cwur INTO 'CleanOutputs/cwur_avg_score'
USING org.apache.pig.piggybank.storage.CSVExcelStorage(',');
cwur_queried = LIMIT ordered_avg_scores_cwur 10;
DUMP cwur_queried;



--- QUERY 2 ---
-- What are the top 10 universities by number of international students in times ratings --
--It'll be interesting to see if any of the highest ranked colleges have alot of internation students.
--This is got by multiplying num_of_students by internation students. This is a percentage but I've removed the '%'. Divide this by 100 to get num_international_students.
times_int_students = FOREACH times GENERATE
    university_name,
    ROUND(num_students * (float)REPLACE(TRIM(international_students), '%', '') / 100.0) AS num_international_students;

grouped_by_uni = GROUP times_int_students BY university_name;

uni_int_students = FOREACH grouped_by_uni GENERATE
    group AS university_name,
    MAX(times_int_students.num_international_students) AS max_int_students;

top_uni = LIMIT (ORDER uni_int_students BY max_int_students DESC) 10;

STORE top_uni INTO 'CleanOutputs/top10_int_students' USING org.apache.pig.piggybank.storage.CSVExcelStorage(',');
DUMP top_uni;
