.PHONY: generate manifests test

generate:
	controller-gen object paths=./...

manifests:
	controller-gen crd paths=./... output:crd:artifacts:config=config/crd/bases
	controller-gen rbac:roleName=manager-role paths=./... output:rbac:artifacts:config=config/rbac

test: generate manifests
	test -z "$$(gofmt -l . | tee /dev/stderr)"
	go vet ./...
	go test ./...
