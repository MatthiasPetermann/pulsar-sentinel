PRODUCT = "pulsar-sentinel"
BUILD_TAG = `git describe --tag`
TAG = `git describe --tag| sed s/^v//`
ARCH = $(shell go env GOARCH)
OS = $(shell go env GOOS)

build: 
	CGO_ENABLED=0 go build -ldflags '-extldflags "-static"' -ldflags "-X main.Version=$(BUILD_TAG)"

package: build
	mkdir -p dist/$(PRODUCT)-$(TAG)-$(OS)-$(ARCH)
	cp $(PRODUCT) dist/$(PRODUCT)-$(TAG)-$(OS)-$(ARCH)/
	cp README.md dist/$(PRODUCT)-$(TAG)-$(OS)-$(ARCH)/
	tar -czvf $(PRODUCT)-$(TAG)-$(OS)-$(ARCH).tar.gz -C dist $(PRODUCT)-$(TAG)-$(OS)-$(ARCH)

clean:
	rm -rf dist $(PRODUCT) *.tar.gz

all: package

.DEFAULT_GOAL := all
.PHONY: all build package clean
