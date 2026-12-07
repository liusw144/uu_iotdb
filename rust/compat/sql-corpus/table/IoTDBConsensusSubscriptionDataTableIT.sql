flush
select count(*) from t1
insert into t1(tag1, s_int32, s_int64, s_float, s_double, s_bool, s_text, time) values ('bootstrap', 0, 0, 0.0, 0.0, true, 'bootstrap', 0)
flush
flush
