.PHONY: check py-check py-test js-check test

check: py-check py-test js-check

py-check:
	python3 -m compileall -q engine scripts

py-test:
	python3 -m pytest tests -q

js-check:
	bun test index.test.mjs page/usage-panel-logic.test.mjs

test: py-test js-check
