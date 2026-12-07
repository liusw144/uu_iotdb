CREATE DATABASE test_rpad_function
USE test_rpad_function
CREATE TABLE t1(id INT32 FIELD, c_blob_data BLOB FIELD, c_blob_pad BLOB FIELD, c_text_data TEXT FIELD, c_int_data INT32 FIELD, c_int_size INT32 FIELD)
INSERT INTO t1(time, id, c_blob_data, c_blob_pad, c_text_data, c_int_data) VALUES (1, 1, x'AABB', x'00', 'text', 123)
INSERT INTO t1(time, id, c_blob_data, c_blob_pad) VALUES (2, 2, x'FF', x'12345678')
INSERT INTO t1(time, id, c_blob_data, c_blob_pad) VALUES (3, 3, x'0102030405060708', x'FF')
INSERT INTO t1(time, id, c_blob_data, c_blob_pad) VALUES (4, 4, x'ABCDEF', x'00')
INSERT INTO t1(time, id, c_blob_data, c_blob_pad) VALUES (5, 5, x'', x'AB')
INSERT INTO t1(time, id, c_blob_pad, c_int_size) VALUES (6, 6, x'00', 5)
INSERT INTO t1(time, id, c_blob_data, c_int_size) VALUES (7, 7, x'AA', 5)
INSERT INTO t1(time, id, c_blob_data, c_blob_pad) VALUES (8, 8, x'AA', x'00')
INSERT INTO t1(time, id, c_blob_data, c_blob_pad) VALUES (9, 9, x'AA', x'')
SELECT time, RPAD(c_blob_data, 5, c_blob_pad) as "rpad" FROM t1 WHERE id = 1
SELECT time, RPAD(c_blob_data, 7, c_blob_pad) as "rpad" FROM t1 WHERE id = 2
SELECT time, RPAD(c_blob_data, 6, c_blob_pad) as "rpad" FROM t1 WHERE id = 2
SELECT time, RPAD(c_blob_data, 4, c_blob_pad) as "rpad" FROM t1 WHERE id = 5
SELECT time, RPAD(c_blob_data, 4, c_blob_pad) as "rpad" FROM t1 WHERE id = 3
SELECT time, RPAD(c_blob_data, 0, c_blob_pad) as "rpad" FROM t1 WHERE id = 1
SELECT time, RPAD(c_blob_data, 3, c_blob_pad) as "rpad" FROM t1 where id = 4
SELECT time, RPAD(c_blob_data, c_int_size, c_blob_pad) as "rpad_result" FROM t1 WHERE id = 6
SELECT time, RPAD(c_blob_data, c_int_size, c_blob_pad) as "rpad_result" FROM t1 WHERE id = 7
SELECT time, RPAD(c_blob_data, c_int_size, c_blob_pad) as "rpad_result" FROM t1 WHERE id = 8
SELECT RPAD(c_blob_data, -1, c_blob_pad) FROM t1 WHERE id = 1
SELECT RPAD(c_blob_data, 5, c_blob_pad) FROM t1 WHERE id = 9
SELECT RPAD(c_text_data, 5, c_blob_pad) FROM t1 WHERE id = 1
SELECT RPAD(c_blob_data, '5', c_blob_pad) FROM t1 WHERE id = 1
SELECT RPAD(c_blob_data, 5, c_int_data) FROM t1 WHERE id = 1
