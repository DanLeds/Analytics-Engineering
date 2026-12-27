{% docs __overview__ %}

# Document fraud: analytics engineering with dbt

This project turns raw document control events into tested, documented tables for fraud analysis.
All data is synthetic: no real person, document or client.

**Where to start**

- `fct_document_controls`: one row per control event, the most detailed table
- `fct_control_scores_summary`: one row per control score, with OK, KO and NA rates
- `fct_control_results_monthly`: results by month, channel, document category and control
- `fct_control_scores_history`: one frozen snapshot per day

**The rule behind every status**: one KO makes the document KO. Otherwise the most recent control decides.

Open the lineage graph with the button at the bottom right.

[Source code](https://github.com/DanLeds/Analytics-Engineering)

{% enddocs %}
