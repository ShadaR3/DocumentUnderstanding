up:        ## поднять сервисы
\tdocker compose up -d
down:      ## остановить
\tdocker compose down
preprocess-local: ## запуск препроцессинга локально
\tpython -m pipelines.spark_jobs.preprocess --conf conf/local.yaml
airflow-up: ## только airflow
\tdocker compose up -d airflow
