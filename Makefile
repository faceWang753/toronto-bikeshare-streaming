.PHONY: test up replay e2e down

test:  ## unit tests: producer, dashboard, reference implementation, Flink job
	cd producer && python -m pytest -q
	cd dashboard && python -m pytest -q
	cd e2e && python -m pytest -q
	cd flink-job && mvn -B -q test

up:  ## live feed -> Kafka -> Flink -> dashboard on http://localhost:8000
	docker compose up --build

replay:  ## the same, fed from the sample capture at 60x speed
	PRODUCER_ARGS="replay /data/sample.jsonl.gz --speed 60" docker compose up --build

e2e:  ## replay the sample capture and compare the job's output with the batch reference
	bash e2e/run.sh

down:
	docker compose down -v --remove-orphans
