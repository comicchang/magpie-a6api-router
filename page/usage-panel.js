"use strict";

const {
  aggregateA6apiDomainUsage,
  aggregateA6apiSummaryFallback,
  formatA6apiSummary,
  renderA6apiAccountsHtml,
  renderA6apiModelsHtml,
} = globalThis.__A6API_USAGE_LOGIC__;

(async () => {
  try {
    await magpie.ready;
  } catch {
    /* standalone */
  }
  let agg = aggregateA6apiDomainUsage(globalThis.__MAGPIE_DOMAIN_USAGE__, "today");
  if (!agg) {
    let summary = null;
    try {
      summary = await magpie.read("usage:summary", { period: "today" });
    } catch {
      summary = null;
    }
    agg = aggregateA6apiSummaryFallback(summary);
  }
  document.getElementById("a6-usage-sum").textContent = formatA6apiSummary(agg);

  const acctsEl = document.getElementById("a6-accounts");
  const acctsHtml = renderA6apiAccountsHtml(agg.accounts);
  if (acctsHtml) {
    acctsEl.innerHTML = acctsHtml;
    acctsEl.hidden = false;
  } else {
    acctsEl.innerHTML = "";
    acctsEl.hidden = true;
  }

  const tb = document.querySelector("#a6-usage-tbl tbody");
  tb.innerHTML = renderA6apiModelsHtml(agg.models);
})();
