import "./usage-panel-logic.js";

const logic = globalThis.__A6API_USAGE_LOGIC__;

export const {
  esc,
  fmtTok,
  fmtUsd,
  stripA6apiPrefix,
  isA6apiEntry,
  aggregateA6apiDomainUsage,
  aggregateA6apiSummaryFallback,
  formatA6apiSummary,
  renderA6apiAccountsHtml,
  renderA6apiModelsHtml,
} = logic;

export default logic;
