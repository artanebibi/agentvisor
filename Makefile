CLUSTER    := agentvisor
CNPG_CHART := 0.30.0
KPS_CHART  := 96.9.1
CERT_CHART := v1.22.0
ETCD_IMAGE := gcr.io/etcd-development/etcd:v3.7.5

IMAGES     := agents/pipeline=pipeline-agent mocks/source-api=source-api mocks/dest-api=dest-api operator=operator

OPERATOR_TOOLS := docker run --rm -v "$(CURDIR)/operator:/src" -v agentvisor-go:/go/pkg -v agentvisor-gocache:/root/.cache agentvisor/operator-tools:dev

export MSYS_NO_PATHCONV := 1
export KUBECONFIG := $(CURDIR)/.kube/$(if $(filter agentvisor,$(CLUSTER)),config,$(CLUSTER))
export HELM_CACHE_HOME := $(CURDIR)/.kube/helm-$(CLUSTER)
ifeq ($(OS),Windows_NT)
  SHELL := C:/PROGRA~1/Git/bin/bash.exe
  export PATH := $(CURDIR)/.tools/bin;$(PATH);$(LOCALAPPDATA)/Kiri/bin
else
  SHELL := bash
  export PATH := $(CURDIR)/.tools/bin:$(PATH)
endif
.SHELLFLAGS := -eu -o pipefail -c

.PHONY: migrate plugin lease replicate sync clusters deploy-all peer-certs witness external pki stop-all start-all clean-all two-clusters help tools cluster stop start clean images mocks pod-kill drain crash node-loss spot e2e summary gemini-key gemini test test-sdk test-pipeline test-mocks test-operator operator-tools operator deploy postgres cert-manager monitoring grafana

help:
	@echo "targets: tools cluster stop start clean images mocks pod-kill drain crash node-loss spot e2e summary gemini-key gemini test operator deploy postgres cert-manager monitoring grafana"
	@echo "two clusters: clusters deploy-all two-clusters replicate lease migrate plugin sync witness external stop-all start-all clean-all, and stop-east start-east stop-west start-west"

tools:
	@bash tools.sh .tools/bin

cluster:
	@mkdir -p .kube
	kind create cluster --name $(CLUSTER) --config deploy/kind/$(if $(filter agentvisor,$(CLUSTER)),cluster,pair).yaml --wait 120s
	kubectl wait --for=condition=Ready nodes --all --timeout=120s

stop:
	docker stop $$(kind get nodes --name $(CLUSTER))

start:
	docker start $$(kind get nodes --name $(CLUSTER) | sort)
	@for i in $$(seq 60); do kubectl get nodes >/dev/null 2>&1 && break; [ $$i -lt 60 ] || { echo "API server did not come back"; exit 1; }; sleep 2; done
	kubectl wait --for=condition=Ready nodes --all --timeout=120s

clean:
	kind delete cluster --name $(CLUSTER)

clusters: pki
	$(MAKE) cluster CLUSTER=east
	$(MAKE) cluster CLUSTER=west
	$(MAKE) witness external

pki:
	@bash deploy/pki/create.sh .pki

witness: pki
	docker rm -f agentvisor-witness >/dev/null 2>&1 || true
	docker run -d --name agentvisor-witness --network kind -p 127.0.0.1:12379:2379 \
	  -v agentvisor-witness:/data -v "$(CURDIR)/.pki/witness:/pki:ro" $(ETCD_IMAGE) etcd \
	  --name witness --data-dir /data \
	  --listen-client-urls https://0.0.0.0:2379 --advertise-client-urls https://agentvisor-witness:2379 \
	  --client-cert-auth --trusted-ca-file /pki/ca.crt --cert-file /pki/tls.crt --key-file /pki/tls.key

external:
	docker build -q -t agentvisor/source-api:dev mocks/source-api
	docker build -q -t agentvisor/dest-api:dev mocks/dest-api
	docker rm -f agentvisor-source-api agentvisor-dest-api >/dev/null 2>&1 || true
	docker run -d --name agentvisor-source-api --network kind -p 127.0.0.1:18080:8080 agentvisor/source-api:dev
	docker run -d --name agentvisor-dest-api --network kind -p 127.0.0.1:18081:8080 -e HONOUR_IDEMPOTENCY_KEY=true agentvisor/dest-api:dev

deploy-all: deploy-east deploy-west

deploy-%:
	$(MAKE) images CLUSTER=$* IMAGES="agents/pipeline=pipeline-agent sdk/python=migrate operator=operator"
	$(MAKE) deploy CLUSTER=$*
	$(MAKE) operator CLUSTER=$*
	$(MAKE) peer-certs CLUSTER=$*
	$(MAKE) sync CLUSTER=$*

peer-certs:
	kubectl create secret tls agentvisor-ca -n agentvisor --cert=.pki/ca/tls.crt --key=.pki/ca/tls.key --dry-run=client -o yaml | kubectl apply -f -
	sed 's/CLUSTER/$(CLUSTER)/g' deploy/pki/certificates.yaml | kubectl apply -f -
	kubectl wait --for=condition=Ready certificate/agentvisor-peer-tls certificate/agentvisor-witness-tls -n agentvisor --timeout=60s

sync:
	kubectl apply -f deploy/sync/sync.yaml
	sed 's/PEER/$(if $(filter east,$(CLUSTER)),west,east)/g' deploy/sync/peer.yaml | kubectl apply -f -
	kubectl rollout restart deployment/agentvisor-sync -n agentvisor
	kubectl rollout status deployment/agentvisor-sync -n agentvisor --timeout=120s

stop-%:
	$(MAKE) stop CLUSTER=$*

start-%:
	$(MAKE) start CLUSTER=$*

stop-all: stop-east stop-west
	docker stop agentvisor-witness agentvisor-source-api agentvisor-dest-api

start-all: start-east start-west
	docker start agentvisor-witness agentvisor-source-api agentvisor-dest-api

clean-all:
	$(MAKE) clean CLUSTER=east
	$(MAKE) clean CLUSTER=west
	docker rm -f agentvisor-witness agentvisor-source-api agentvisor-dest-api
	docker volume rm agentvisor-witness

replicate:
	uv run --no-project --python 3.12 test/e2e/replicate.py

lease:
	uv run --no-project --python 3.12 test/e2e/lease.py

plugin: operator-tools
	docker run --rm -v "$(CURDIR)/operator:/src" -v "$(CURDIR)/.tools/bin:/out" -v agentvisor-go:/go/pkg -v agentvisor-gocache:/root/.cache \
	  -e CGO_ENABLED=0 -e GOOS=$(if $(filter Windows_NT,$(OS)),windows,$(shell uname | tr A-Z a-z)) \
	  agentvisor/operator-tools:dev go build -o /out/kubectl-agentvisor$(if $(filter Windows_NT,$(OS)),.exe) ./cmd/kubectl-agentvisor

migrate: plugin
	uv run --no-project --python 3.12 test/e2e/migrate.py

two-clusters:
	uv run --no-project --python 3.12 test/e2e/two_clusters.py

images:
	@for entry in $(IMAGES); do \
	  dir=$${entry%%=*}; image=agentvisor/$${entry##*=}:dev; \
	  if [ ! -f $$dir/Dockerfile ]; then echo "skip $$image: no $$dir/Dockerfile yet"; continue; fi; \
	  docker build -t $$image --build-context sdk=sdk/python $$dir; \
	  kind load docker-image $$image --name $(CLUSTER); \
	done

deploy: postgres cert-manager monitoring

postgres:
	helm upgrade --install cnpg cloudnative-pg --repo https://cloudnative-pg.github.io/charts \
	  --version $(CNPG_CHART) -n cnpg-system --create-namespace \
	  -f deploy/cnpg/operator-values.yaml --wait --timeout 5m
	@for i in 1 2 3 4 5 6; do kubectl apply -f deploy/cnpg/postgres.yaml && break; [ $$i -lt 6 ] || exit 1; sleep 5; done
	kubectl wait --for=condition=Ready cluster/postgres -n agentvisor --timeout=300s

cert-manager:
	helm upgrade --install cert-manager cert-manager --repo https://charts.jetstack.io \
	  --version $(CERT_CHART) -n cert-manager --create-namespace \
	  -f deploy/cert-manager/values.yaml --wait --timeout 5m

monitoring:
	helm upgrade --install monitoring kube-prometheus-stack --repo https://prometheus-community.github.io/helm-charts \
	  --version $(KPS_CHART) -n monitoring --create-namespace \
	  -f deploy/observability/kube-prometheus-stack-values.yaml --wait --timeout 5m
	kubectl wait --for=condition=Available prometheus --all -n monitoring --timeout=300s
	kubectl apply -f deploy/observability/monitors.yaml
	kubectl create configmap agentvisor-dashboard -n monitoring --from-file=agentvisor.json=deploy/observability/dashboard.json --dry-run=client -o yaml \
	  | kubectl label --local -f - grafana_dashboard=1 -o yaml | kubectl apply -f -

grafana:
	@echo "user: admin  password: $$(kubectl get secret monitoring-grafana -n monitoring -o jsonpath='{.data.admin-password}' | base64 -d)"
	kubectl port-forward -n monitoring svc/monitoring-grafana 3000:80

mocks:
	kubectl apply -f deploy/mocks
	kubectl rollout restart deployment/source-api deployment/dest-api -n agentvisor
	kubectl rollout status deployment/source-api -n agentvisor --timeout=120s
	kubectl rollout status deployment/dest-api -n agentvisor --timeout=120s

pod-kill:
	uv run --no-project --python 3.12 test/e2e/pod_kill.py

drain:
	uv run --no-project --python 3.12 test/e2e/drain.py

crash:
	uv run --no-project --python 3.12 test/e2e/crash.py

node-loss:
	uv run --no-project --python 3.12 test/e2e/node_loss.py

spot:
	uv run --no-project --python 3.12 test/e2e/spot.py

SCENARIO ?= all
MODE     ?= both
RUNS     ?= 1

e2e:
	uv run --no-project --python 3.12 test/e2e/run.py --scenario $(SCENARIO) --mode $(MODE) --runs $(RUNS)

summary:
	uv run --no-project --python 3.12 --with matplotlib==3.11.2 test/e2e/summary.py

GEMINI_MODEL ?= gemini-3.5-flash-lite
GEMINI_RPM   ?= 10

gemini-key:
	@read -rsp "Gemini API key (it will not be shown): " key; echo; \
	  [ -n "$$key" ] || { echo "no key given"; exit 1; }; \
	  printf '{"apiVersion":"v1","kind":"Secret","metadata":{"name":"gemini","namespace":"agentvisor"},"stringData":{"GOOGLE_API_KEY":"%s"}}' "$$key" \
	  | kubectl apply --server-side --force-conflicts -f -

gemini:
	uv run --no-project --python 3.12 test/e2e/run.py --scenario drain --mode agentvisor --llm $(GEMINI_MODEL) --requests-per-minute $(GEMINI_RPM)
	uv run --no-project --python 3.12 test/e2e/run.py --scenario node_stopped --mode agentvisor --llm $(GEMINI_MODEL) --requests-per-minute $(GEMINI_RPM)

test: test-sdk test-pipeline test-mocks test-operator

test-sdk:
	cd sdk/python && uv run pytest -q

test-pipeline:
	cd agents/pipeline && uv run pytest -q

test-mocks:
	cd mocks/dest-api && uv run pytest -q
	cd mocks/source-api && uv run pytest -q

operator-tools:
	docker build -q -t agentvisor/operator-tools:dev operator/tools

test-operator: operator-tools
	ETCD_IMAGE=$(ETCD_IMAGE) bash operator/tools/test.sh

operator:
	kubectl apply -k operator/config/default
	kubectl rollout restart deployment/agentvisor-controller-manager -n agentvisor-system
	kubectl rollout status deployment/agentvisor-controller-manager -n agentvisor-system --timeout=120s
