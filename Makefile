# make kind-up && make demo
SHELL := bash
CLUSTER ?= fleet
CONTEXT := kind-$(CLUSTER)
SCENARIO ?= default
IMG ?= gpu-fleet-repair-controller:dev
CONTROLLER_GEN ?= go run sigs.k8s.io/controller-tools/cmd/controller-gen@v0.17.3
KUBECTL := kubectl --context $(CONTEXT)
export KUBE_CONTEXT := $(CONTEXT)

.PHONY: build test vet generate images kind-up kind-down deploy demo e2e measure designs load summary

build:
	go build ./...

vet:
	go vet ./...

test:
	go test ./...

generate: ## deepcopy, CRDs and RBAC
	$(CONTROLLER_GEN) object paths=./api/v1alpha1
	$(CONTROLLER_GEN) crd paths=./api/v1alpha1 output:crd:artifacts:config=config/crd/bases
	$(CONTROLLER_GEN) rbac:roleName=gpu-fleet-repair-controller paths=./internal/controller output:rbac:artifacts:config=config/rbac

images:
	CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o bin/linux/ ./cmd/controller ./hack/devfleet ./hack/runbook
	docker build -q --build-arg BIN=controller -t $(IMG) .
	docker build -q --build-arg BIN=devfleet -t devfleet:dev .
	docker build -q --build-arg BIN=runbook -t runbook:dev .

kind-up: ## create the cluster if it does not exist
	@kind get clusters 2>/dev/null | grep -qx $(CLUSTER) || kind create cluster --name $(CLUSTER) --config hack/kind-config.yaml --wait 120s

kind-down:
	kind delete cluster --name $(CLUSTER)

deploy: images ## install the controller and the development endpoints
	kind load docker-image $(IMG) devfleet:dev runbook:dev --name $(CLUSTER)
	$(KUBECTL) apply --server-side --force-conflicts -k config/dev
	$(KUBECTL) -n gpu-fleet rollout restart deploy/gpu-fleet-repair-controller
	$(KUBECTL) -n gpu-fleet rollout status deploy/gpu-fleet-repair-controller --timeout=90s

demo: deploy ## replay one scenario and print each host's path
	bash hack/start-scenario.sh $(SCENARIO)
	go run ./cmd/fleetctl wait --context $(CONTEXT) --scenario hack/devfleet/scenarios/$(SCENARIO).yaml
	go run ./cmd/fleetctl report --context $(CONTEXT)

REPLAYS ?= 1
e2e: deploy ## replay test; KILL_EVERY=20s also kills the controller
	FLEET_SCENARIO=$(SCENARIO) FLEET_KILL_EVERY=$(KILL_EVERY) FLEET_REPEAT=$(REPLAYS) go test ./test/e2e -count=1 -v -timeout 10m

REPEAT ?= 3
METHOD ?= controller
measure: deploy ## time repairs for METHOD=controller or METHOD=runbook
	mkdir -p results/kind
	FLEET_SCENARIO=$(SCENARIO) FLEET_METHOD=$(METHOD) FLEET_REPEAT=$(REPEAT) FLEET_KILL_EVERY=$(KILL_EVERY) \
	FLEET_OUT=$(CURDIR)/results/kind/$(SCENARIO)-$(METHOD)$(if $(KILL_EVERY),-killed-every-$(KILL_EVERY)).json \
	go test ./test/e2e -count=1 -v -timeout 40m

designs: ## interrupt each design at every step
	DESIGNS_OUT=$(CURDIR)/results/designs.json go test ./test/designs -count=1

LOAD_CASE ?= fleet
LOAD_HOSTS ?= 1000
ENVTEST_K8S_VERSION ?= 1.32.x
summary: ## print the tables of the README and write-up from results/
	@go run ./hack/summary

load: ## many hosts on a real API server: LOAD_CASE=fleet, storm or hung-bmc (Linux)
	mkdir -p results/load
	assets=$$(go run sigs.k8s.io/controller-runtime/tools/setup-envtest@release-0.20 use $(ENVTEST_K8S_VERSION) -p path) && \
	KUBEBUILDER_ASSETS=$$assets ENVTEST_K8S_VERSION=$(ENVTEST_K8S_VERSION) LOAD_CASE=$(LOAD_CASE) LOAD_HOSTS=$(LOAD_HOSTS) \
	LOAD_OUT=$(CURDIR)/results/load/$(LOAD_CASE)-$(LOAD_HOSTS).json go test ./test/load -count=1 -v -timeout 20m
