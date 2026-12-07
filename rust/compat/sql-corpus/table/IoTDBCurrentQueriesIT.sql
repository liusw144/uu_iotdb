USE information_schema
set configuration "query_cost_stat_window"='1'
SELECT * FROM current_queries WHERE state='RUNNING'
SELECT * FROM queries_costs_histogram
SELECT * FROM current_queries WHERE state='FINISHED'
SELECT * FROM current_queries
SELECT * FROM queries_costs_histogram
SELECT * FROM information_schema.current_queries
SELECT * FROM information_schema.queries_costs_histogram
USE information_schema
set configuration "query_cost_stat_window"='0'
SELECT * FROM current_queries WHERE state='FINISHED'
set configuration "query_cost_stat_window"='1040000000'
set configuration "query_cost_stat_window"='10400000000'
