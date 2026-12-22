.PHONY: check py-check py-test js-check test fortune

check: py-check py-test js-check

py-check:
	python3 -m compileall -q engine scripts

py-test:
	python3 -m pytest tests -q

js-check:
	bun test index.test.mjs page/usage-panel-logic.test.mjs

test: py-test js-check

fortune:
	@printf '%s\n' \
	  '【路由老中医签】' \
	  '  今日宜：避高价主池，择低延迟直连，保底池宽莫贪窄。' \
	  '  今日忌：对 429 硬刚、盲信标称单价、忽略缓存命中差。'
