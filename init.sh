#This file creates and puts my cleaned data into hadoop
hdfs dfs -mkdir -p /user/hive/2025-csc-1109/cleaned_cwur
hdfs dfs -mkdir -p /user/hive/2025-csc-1109/cleaned_schools
hdfs dfs -mkdir -p /user/hive/2025-csc-1109/cleaned_shanghai
hdfs dfs -mkdir -p /user/hive/2025-csc-1109/cleaned_times
hdfs dfs -mkdir -p /user/hive/2025-csc-1109/joined

hdfs dfs -put -f /lab/2025-csc-1109/CleanOutputs/cleaned_cwur/part-m-00000 /user/hive/2025-csc-1109/cleaned_cwur
hdfs dfs -put -f /lab/2025-csc-1109/CleanOutputs/cleaned_schools/part-m-00000 /user/hive/2025-csc-1109/cleaned_schools
hdfs dfs -put -f /lab/2025-csc-1109/CleanOutputs/cleaned_shanghai/part-m-00000 /user/hive/2025-csc-1109/cleaned_shanghai
hdfs dfs -put -f /lab/2025-csc-1109/CleanOutputs/cleaned_times/part-m-00000 /user/hive/2025-csc-1109/cleaned_times
hdfs dfs -put -f CleanOutputs/joined/part-r-00000 /user/hive/2025-csc-1109/joined/
