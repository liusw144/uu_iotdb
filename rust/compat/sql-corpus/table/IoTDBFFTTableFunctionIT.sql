CREATE DATABASE test_fft
USE test_fft
CREATE TABLE signal(device_id STRING TAG, temperature DOUBLE FIELD, speed INT32 FIELD, note STRING FIELD)
INSERT INTO signal(time, device_id, temperature, speed, note) VALUES (0, 'd1', 1.0, 1, 'ok')
INSERT INTO signal(time, device_id, temperature, speed, note) VALUES (1000, 'd1', 0.0, 2, 'ok')
INSERT INTO signal(time, device_id, temperature, speed, note) VALUES (2000, 'd1', 0.0, 3, 'ok')
INSERT INTO signal(time, device_id, temperature, speed, note) VALUES (3000, 'd1', 0.0, 4, 'ok')
INSERT INTO signal(time, device_id, temperature, speed, note) VALUES (0, 'd2', 2.0, 4, 'ok')
INSERT INTO signal(time, device_id, temperature, speed, note) VALUES (1000, 'd2', 0.0, 3, 'ok')
INSERT INTO signal(time, device_id, temperature, speed, note) VALUES (2000, 'd2', 0.0, 2, 'ok')
INSERT INTO signal(time, device_id, temperature, speed, note) VALUES (3000, 'd2', 0.0, 1, 'ok')
CREATE TABLE single_row(device_id STRING TAG, value DOUBLE FIELD)
INSERT INTO single_row(time, device_id, value) VALUES (0, 'd1', 1.0)
CREATE TABLE no_numeric(device_id STRING TAG, note STRING FIELD)
INSERT INTO no_numeric(time, device_id, note) VALUES (0, 'd1', 'ok')
CREATE TABLE with_null(device_id STRING TAG, value DOUBLE FIELD)
INSERT INTO with_null(time, device_id, value) VALUES (0, 'd1', 1.0)
INSERT INTO with_null(time, device_id, value) VALUES (1000, 'd1', null)
CREATE TABLE irregular(device_id STRING TAG, value DOUBLE FIELD)
INSERT INTO irregular(time, device_id, value) VALUES (0, 'd1', 1.0)
INSERT INTO irregular(time, device_id, value) VALUES (1000, 'd1', 2.0)
INSERT INTO irregular(time, device_id, value) VALUES (2500, 'd1', 3.0)
CREATE TABLE custom_time_signal(event_time TIMESTAMP TIME, value DOUBLE FIELD)
INSERT INTO custom_time_signal(event_time, value) VALUES (0, 1.0)
INSERT INTO custom_time_signal(event_time, value) VALUES (1000, 0.0)
INSERT INTO custom_time_signal(event_time, value) VALUES (2000, 0.0)
INSERT INTO custom_time_signal(event_time, value) VALUES (3000, 0.0)
FLUSH
SELECT * FROM FFT(DATA => signal PARTITION BY device_id ORDER BY time, SAMPLE_INTERVAL => 1s, N => 4) ORDER BY device_id, frequency_index
SELECT frequency_index, frequency, temperature_real, temperature_imag FROM FFT(DATA => (SELECT time, temperature FROM signal WHERE device_id='d1') ORDER BY time) ORDER BY frequency_index
SELECT frequency_index, frequency, value_real, value_imag FROM FFT(DATA => custom_time_signal ORDER BY event_time, TIMECOL => 'event_time', SAMPLE_INTERVAL => 1s, N => 4) ORDER BY frequency_index
SELECT frequency_index, frequency, speed_real, speed_imag FROM FFT(DATA => (SELECT time, speed FROM signal WHERE device_id='d1') ORDER BY time, SAMPLE_INTERVAL => 1s, N => 2) ORDER BY frequency_index
SELECT frequency_index, frequency, temperature_real, temperature_imag FROM FFT(DATA => (SELECT time, temperature FROM signal WHERE device_id='d1') ORDER BY time, SAMPLE_INTERVAL => 1s, N => 8) ORDER BY frequency_index
SELECT frequency_index, temperature_real, temperature_imag FROM FFT(DATA => (SELECT time, temperature FROM signal WHERE device_id='d1') ORDER BY time, SAMPLE_INTERVAL => 1s, N => 4, NORM => 'forward') ORDER BY frequency_index
SELECT frequency_index, temperature_real, temperature_imag FROM FFT(DATA => (SELECT time, temperature FROM signal WHERE device_id='d1') ORDER BY time, SAMPLE_INTERVAL => 1s, N => 4, NORM => 'ortho') ORDER BY frequency_index
SELECT * FROM FFT(DATA => irregular PARTITION BY device_id ORDER BY time) ORDER BY frequency_index
SELECT * FROM FFT(DATA => irregular PARTITION BY device_id ORDER BY time, SAMPLE_INTERVAL => 1s) ORDER BY frequency_index
SELECT * FROM FFT(DATA => signal PARTITION BY device_id, SAMPLE_INTERVAL => 1s)
SELECT * FROM FFT(DATA => single_row PARTITION BY device_id ORDER BY time)
SELECT * FROM FFT(DATA => no_numeric PARTITION BY device_id ORDER BY time, SAMPLE_INTERVAL => 1s)
SELECT * FROM FFT(DATA => with_null PARTITION BY device_id ORDER BY time, SAMPLE_INTERVAL => 1s)
SELECT * FROM FFT(DATA => signal PARTITION BY device_id ORDER BY time, N => 65537)
USE test_fft
