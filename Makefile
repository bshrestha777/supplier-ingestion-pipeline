STACK ?= supply-lakehouse-dev

.PHONY: install demo test lint deploy

install:
	pip install -r requirements-dev.txt

demo:
	python scripts/run_local.py

test:
	pytest

lint:
	ruff check .
	ruff format --check .
	cfn-lint infrastructure/template.yaml

# Usage: make deploy ARTIFACT_BUCKET=your-bucket
deploy:
	aws cloudformation package --template-file infrastructure/template.yaml \
		--s3-bucket $(ARTIFACT_BUCKET) --output-template-file packaged.yaml
	aws cloudformation deploy --template-file packaged.yaml --stack-name $(STACK) \
		--parameter-overrides ArtifactBucket=$(ARTIFACT_BUCKET) --capabilities CAPABILITY_IAM
