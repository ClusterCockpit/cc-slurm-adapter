.PHONY: cc-slurm-adapter clean format deb rpm

VERSION ?= $(shell git describe --tags --always | sed 's/^v//')
ARCH ?= $(shell uname -m)

cc-slurm-adapter:
	go build ./cmd/cc-slurm-adapter
	go vet ./...

clean:
	go clean
	rm -f cc-slurm-adapter
	rm -f dist/*

deb: cc-slurm-adapter
	mkdir -p dist
	ARCH=$(ARCH) VERSION=$(VERSION) nfpm pkg -f nfpm.yaml -t dist/ -p deb

rpm: cc-slurm-adapter
	mkdir -p dist
	ARCH=$(ARCH) VERSION=$(VERSION) nfpm pkg -f nfpm.yaml -t dist/ -p rpm

format:
	go fmt ./...

update:
	go get -u ./...
	go mod tidy
