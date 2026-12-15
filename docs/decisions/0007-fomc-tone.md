# 0007: Tone of FOMC texts from word rules

**Status:** Accepted

**Context:** The question now includes the tone of the Fed's statements and
minutes, not only the rate decision. Dagster loads the texts as published. The
Dagster repo chose word rules over a language model and measured them on 496
sentences that researchers labelled (macro F1 0.58; its decision record 0006).
Scoring is a transform, so each platform has to compute it itself.

**Decision:**

- The rules move here unchanged. Spark runs them with its own regular
  expressions, not a Python function: the labels match Python's on all 496 test
  sentences and on all 14,953 sentences of the documents.
- Silver keeps the paragraphs of running text: a paragraph that does not end
  like a sentence (names, headings, list items) goes, and so do footnotes,
  votes and the press office line. Sentences break after `.`, `!` or `?` before a
  capital letter, but not after an initial, "U.S." or a title.
- `tone` is (hawkish - dovish sentences) / all sentences, the measure of Shah et
  al. 2023. Neutral sentences count, so a long, mostly factual text scores closer
  to 0 than a short statement.
- Returns around each release use the event window of decision record 0004,
  keyed by document. The minutes come out three weeks after the meeting, so the
  decision window cannot show their effect.
- The statement of March 23, 2020 is left out, as in 0004. Checks on texts only
  warn: a layout change at the Fed must not stop the price tables.
- The check on labelled sentences is an integration test. The data is under a
  non-commercial licence and is downloaded for each run.

**Consequence:** The tone shows the words of the text, not the market's
surprise. The rules and the sentence breaks use `\b`, lazy repeats and
lookbehind. Snowflake's regular expressions are based on POSIX, so check first
whether the dbt copy can use them as they are; the planned match check between
the two gold layers will show any difference. The job was renamed to `fomc_media_stocks_transform_prices_rates_and_tone`,
so Dagster's `databricks_job_name` has to change the same day.
