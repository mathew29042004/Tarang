# TARANG. Everything builds inside Docker: no local Go, Java or Maven needed.
SHELL := /bin/bash
M2    := -v tarang-m2:/root/.m2
GOMOD := -v tarang-gomod:/go/pkg/mod
MVN   := docker run --rm -v "$(CURDIR)/flink-jobs":/src -w /src $(M2) maven:3-eclipse-temurin-21 mvn -B -q
GO    := docker run --rm -v "$(CURDIR)":/src -w /src/go $(GOMOD) golang:alpine

.PHONY: smoke help proto test test-go test-java jar build up down clean logs status ui \
        upgrade reconcile accuracy latency late-data savepoint chaos throughput results obs k8s-local tf-plan bench-all

help: ## list targets
	@grep -E '^[a-z-]+:.*##' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-12s %s\n", $$1, $$2}'

proto: ## regenerate Go and Java code from schemas/
	docker run --rm -v "$(CURDIR)":/src -w /src golang:alpine sh -c '\
	  apk add --no-cache protobuf protobuf-dev >/dev/null && go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.10 && \
	  protoc -I schemas --go_out=go --go_opt=module=github.com/mathew29042004/tarang/go schemas/tarang/telemetry/v1/telemetry.proto && \
	  protoc -I schemas --java_out=flink-jobs/src/main/java schemas/tarang/telemetry/v1/telemetry.proto'

test: test-go test-java ## all unit and integration tests

test-go:
	$(GO) sh -c 'go vet ./... && go test ./...'

test-java:
	$(MVN) test

jar: ## build the Flink job jar
	$(MVN) package -DskipTests

build: jar ## build all images
	docker compose build

up: build ## start the platform (UI on http://localhost:8080)
	docker compose up -d
	@echo "UI http://localhost:8080   Flink http://localhost:8081   ClickHouse http://localhost:8123"

upgrade: jar ## roll the Flink job to a new jar via savepoint, keeping state
	docker compose build flink-jobmanager
	python3 bench/upgrade_job.py

obs: ## also start Prometheus and Grafana (http://localhost:3000)
	docker compose --profile obs up -d prometheus grafana

down: ## stop everything, keep data
	docker compose --profile obs down

clean: ## stop everything and delete all data volumes
	docker compose --profile obs down -v

logs:
	docker compose logs -f --tail 50

smoke: ## end-to-end check of the running stack: every route, data sanity, Flink, SSE
	python3 bench/smoke.py

status: ## row counts, freshness, checkpoints
	python3 bench/status.py

reconcile: ## lakehouse vs serving layer, 60 minutes ending 15 min ago (late corrections settled)
	docker compose run --rm --no-deps --entrypoint java flink-taskmanager -Xmx700m \
	  -cp '/opt/flink/lib/*:/opt/flink/usrlib/tarang.jar' io.tarang.stream.Reconcile 60 15

accuracy: ## detection precision/recall vs injected faults
	python3 bench/accuracy.py --minutes 180

latency: ## per-stage latency from live data
	python3 bench/latency.py --minutes 60

late-data: ## gateway outage + late upload drill
	python3 bench/late_data.py

savepoint: ## stop with savepoint, change a rule, restore
	python3 bench/savepoint_drill.py

chaos: ## kill TaskManager, bridge, Kafka in turn
	python3 bench/chaos.py all

throughput: ## step the event rate up until Flink falls behind
	python3 bench/throughput.py

results: ## write docs/RESULTS.md from the latest bench runs
	python3 bench/results.py

k8s-local: ## render the Kubernetes manifests (kustomize)
	kubectl kustomize --load-restrictor LoadRestrictionsNone deploy/k8s/overlays/local

tf-plan: ## terraform plan for the AWS deployment
	docker run --rm -v "$(CURDIR)/deploy/aws":/w -w /w hashicorp/terraform:latest init -backend=false
	docker run --rm -v "$(CURDIR)/deploy/aws":/w -w /w hashicorp/terraform:latest validate

bench-all: ## every measurement on a fresh stack (~2 h): make clean up bench-all
	python3 bench/run_all.py

smart-charging: ## overload a depot transformer, watch Flink cap the chargers
	python3 bench/smart_charging.py
