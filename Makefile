.PHONY: check py-check js-check test

check: py-check js-check

py-check:
	python3 -m compileall -q engine scripts

js-check:
	bun test index.test.mjs page/usage-panel-logic.test.mjs

test:
	python3 -m pytest tests -q
	bun test index.test.mjs page/usage-panel-logic.test.mjs
