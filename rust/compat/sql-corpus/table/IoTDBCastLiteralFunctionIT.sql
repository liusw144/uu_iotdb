CREATE DATABASE test_cast_float_literal
USE test_cast_float_literal
CREATE TABLE table_a(time time, device string tag, s_int int32 field)
INSERT INTO table_a(time, device, s_int) VALUES (1, 'd1', 100)
select cast(1.1 as float) from table_a
select cast(1.1 as double) from table_a
select cast(1.9 as int32) from table_a
select cast(1.9 as int64) from table_a
select cast('3.14159' as double) from table_a
select cast('100' as int32) from table_a
select cast(123.456 as string) from table_a
select cast(123 as text) from table_a
select cast(1 as boolean) from table_a
select cast(0 as boolean) from table_a
select cast('true' as boolean) from table_a
select cast(s_int as float) from table_a
select cast(s_int as string) from table_a
