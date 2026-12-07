select tag2, s2 from t_column_filter where time >= 330
flush
flush
flush
flush
flush
select count(*) from t_column_filter
select time, tag1, s1, s2, s3 from t_column_filter order by time
select time, tag1, s1, s2, s3 from t_column_filter order by time
