# Databricks notebook source
# MAGIC %md
# MAGIC # HackHub pipeline
# MAGIC
# MAGIC Builds the HackHub tables in `main.hackhub` from hackathon sources: bronze (raw sources), silver (`hack_projects`, `hack_builders`, `hack_winners`), gold (AI enrichment, similar hacks, merge advice, lineage across quarters, impact score).
# MAGIC
# MAGIC Sources, in order of preference:
# MAGIC 1. `the hackathon project list sheet` export (`/Volumes/main/hackhub/raw/*.xlsx`), all quarters since 2024 Q1. Used when present.
# MAGIC 2. Demo seed (sample rows in the notebook). Always loaded, lowest priority.
# MAGIC
# MAGIC Next: replace the seed with Lakeflow Connect Confluence and Google Drive connectors (need the owner's OAuth sign-in). Enrichment is incremental; merge advice is regenerated each run.

# COMMAND ----------

# DBTITLE 1,Install Excel reader for the project list export
# MAGIC %pip install openpyxl -q

# COMMAND ----------

# DBTITLE 1,Config
CATALOG = "main"
SCHEMA = "hackhub"
RAW_VOLUME = f"/Volumes/{CATALOG}/{SCHEMA}/raw"
LLM = "databricks-claude-sonnet-4-6"
EMBED = "databricks-gte-large-en"
CONFLUENCE = "https://your-company.atlassian.net/wiki"
spark.sql(f"USE CATALOG {CATALOG}")
spark.sql(f"USE SCHEMA {SCHEMA}")

# COMMAND ----------

# DBTITLE 1,Bronze: demo seed (sample data; replace with your own hackathon pages and winners)
# Sample rows so the pipeline runs end to end without any source files. Replace with pages read from your wiki,
# or rely on the project list export / team sign-up sheet / archive CSVs loaded by the next cells.
# Format: page_id|title|category|team (category/team blank when unknown)
from pyspark.sql import functions as F

Q4_2026 = """
1000001|Support Case Triage Bot|Eng Productivity|Jane Doe, John Smith
1000002|Storage Spend Explorer|Cost Efficiency|Alex Kim
1000003|One-Click Data Quality Rules|Simplicity|Maria Garcia, Sam Lee
1000004|Notebook Diff Viewer||Chris Park
1000005|Agent Regression Harness|Building with more ML|Priya Patel, Tom Brown
1000006|Slack Answers from Docs|Eng Productivity|
"""

Q3_2026 = """
900001|Case Triage Assistant|Eng Productivity|Jane Doe
900002|Table Storage Cost Report|Cost Efficiency|Alex Kim, Dana White
900003|Pipeline Lineage Explorer|Simplicity|Lee Wong
900004|Dashboard Version History||Sam Lee
"""

# quarter|page_id|title|award|place (1-3 overall, else blank)|team -- sample winners deck
WINNERS = """
2026-Q3|900001|Case Triage Assistant|Overall winner|1|Jane Doe
2026-Q3|900003|Pipeline Lineage Explorer|Overall winner|2|Lee Wong
2026-Q3|900002|Table Storage Cost Report|Judges choice||Alex Kim, Dana White
2026-Q3|q3-2026-sample-special|Sample Special Award Hack|Special: Most Minutes Saved for Customers||Robin Green
"""

def parse(block, cols):
    return [dict(zip(cols, [c.strip() or None for c in l.split("|")])) for l in block.strip().splitlines()]

rows = [dict(r, quarter="2026-Q4") for r in parse(Q4_2026, ["page_id", "title", "category", "team"])]
rows += [dict(r, quarter="2026-Q3") for r in parse(Q3_2026, ["page_id", "title", "category", "team"])]
# winners missing a wiki page in the list above still become projects
seen = {r["page_id"] for r in rows}
win = parse(WINNERS, ["quarter", "page_id", "title", "award", "place", "team"])
rows += [{"page_id": w["page_id"], "title": w["title"], "category": None, "team": w["team"], "quarter": w["quarter"]} for w in win if w["page_id"] not in seen]

seed = (spark.createDataFrame(rows, "page_id string, title string, category string, team string, quarter string")
        .withColumn("source", F.lit("confluence_seed"))
        .withColumn("ingested_at", F.current_timestamp()))
seed.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("bronze_seed_projects")
winners = (spark.createDataFrame(win, "quarter string, page_id string, title string, award string, place string, team string")
   .withColumn("source_url", F.lit("https://example.com/winners-deck"))
   .withColumn("match_title", F.lit(None).cast("string")))
# Winners of other quarters, transcribed from the winners decks posted in #hackathon (one CSV per batch).
# Columns: quarter,page_id,title,award,place,team,source_url,match_title (match_title = project title in the sheet when it differs)
import glob
if glob.glob(f"{RAW_VOLUME}/winners/*.csv"):
    deck = spark.read.option("header", True).csv(f"{RAW_VOLUME}/winners/*.csv")
    winners = winners.unionByName(deck.select(winners.columns))
(winners.withColumn("place", F.col("place").cast("int"))
   .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("bronze_winners"))
print(spark.table("bronze_winners").count(), "winner rows in bronze_winners")
print(len(rows), "seed projects,", len(win), "winner rows")

# COMMAND ----------

# DBTITLE 1,Bronze: the hackathon project list sheet export (all quarters, when uploaded)
# Download the hackathon project list sheet as .xlsx (keeps every quarter tab) and drop it in the raw volume.
# Tab names are fiscal quarters: FY27 Q3 = calendar 2026 Q3 (FY N Qk -> calendar N-1 Qk).
import glob, re
import pandas as pd

files = sorted(glob.glob(f"{RAW_VOLUME}/*.xlsx"))
if not files:
    print("No project list export in", RAW_VOLUME, "- skipping (seed data only).")
    spark.sql("CREATE TABLE IF NOT EXISTS bronze_project_list (quarter string, category string, title string, team string, video_url string, wiki_url string, functions string, source_file string)")
else:
    def pick(cols, *keys):
        for c in cols:
            if any(k in str(c).lower() for k in keys):
                return c
        return None
    frames = []
    for path in files:
        for tab, df in pd.read_excel(path, sheet_name=None, dtype=str).items():
            m = re.match(r"FY(\d{2})\s*Q([1-4])", tab.strip())
            if not m:
                continue
            quarter = f"{2000 + int(m.group(1)) - 1}-Q{m.group(2)}"
            cols = list(df.columns)
            out = pd.DataFrame({
                "quarter": quarter,
                "category": df[pick(cols, "category")] if pick(cols, "category") else None,
                "title": df[pick(cols, "project name", "project title", "hackathon project")],  # header differs by quarter
                "team": df[pick(cols, "participant")] if pick(cols, "participant") else None,
                "video_url": df[pick(cols, "video")] if pick(cols, "video") else None,
                "wiki_url": df[pick(cols, "wiki")] if pick(cols, "wiki") else None,
                "functions": df[pick(cols, "function")] if pick(cols, "function") else None,
                "source_file": path,
            })
            frames.append(out[out["title"].notna() & (out["title"].str.strip() != "")])
    pdf = pd.concat(frames).astype(str).replace({"nan": None, "None": None})
    spark.createDataFrame(pdf).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("bronze_project_list")
    display(spark.table("bronze_project_list").groupBy("quarter").count().orderBy("quarter"))

# COMMAND ----------

# DBTITLE 1,Bronze: Confluence hackathon archive 2017-2023 (one-time copy)
# One-time copy of the pre-2024 hackathon archive (children of each quarter page under the hackathon root page), made 2026-12-12 via the
# Atlassian integration because the Confluence connector is not approved yet. Titles only (no team, no wiki text). It does not sync:
# re-copy the CSVs, or switch to the Lakeflow Connect Confluence connector once approved.
# Files: raw/confluence_archive/<quarter>_<parentPageId>.csv with columns quarter, event, parent_page_id, page_id, title.
import glob
from pyspark.sql import functions as F
ARCHIVE = f"{RAW_VOLUME}/confluence_archive"
TEMPLATE_PAGES = ["Create a page and add your projects here!", "My Hackathon Project Wiki - Just an example",
                  "Untitled Smart Link 54", "Error"]
if glob.glob(f"{ARCHIVE}/*.csv"):
    arch = (spark.read.option("header", True).option("multiLine", True).option("escape", '"').csv(f"{ARCHIVE}/*.csv")
            .withColumn("title", F.trim(F.regexp_replace("title", r"\s+", " ")))
            .withColumn("event", F.when(F.trim("event") != "", F.trim("event")))
            .filter(~F.col("title").isin(TEMPLATE_PAGES))
            .dropDuplicates(["page_id"])
            .withColumn("ingested_at", F.current_timestamp()))
    arch.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("bronze_confluence_archive")
else:
    spark.sql("""CREATE TABLE IF NOT EXISTS bronze_confluence_archive
                 (quarter STRING, event STRING, parent_page_id STRING, page_id STRING, title STRING, ingested_at TIMESTAMP)""")
display(spark.sql("SELECT quarter, count(*) AS pages, concat_ws(', ', collect_set(event)) AS events FROM bronze_confluence_archive GROUP BY quarter ORDER BY quarter"))

# COMMAND ----------

# DBTITLE 1,Bronze: the team sign-up sheet sign-up sheet (all quarters, when uploaded)
# Download the team sign-up sheet as .xlsx (keeps every tab) into raw/teams/. One tab per hackathon: 'FY27 Q4' (fiscal: FY N Qk = calendar N-1 Qk),
# '2023 Q4' (calendar), 'ML Team Hackathon 2023 Q4' (side event). Admin/pivot tabs are skipped. Columns: A = project, B = team members,
# a later column named *category* or *theme* (when present). It is a sign-up sheet: names can differ from the final wiki title.
import glob, re
import pandas as pd
from pyspark.sql import functions as F

def tab_quarter(name):
    n = name.strip()
    if re.search(r"admin|pivot", n, re.I):
        return None, None
    m = re.fullmatch(r"FY(\d\d) Q([1-4])", n)
    if m:
        return f"{2000 + int(m[1]) - 1}-Q{m[2]}", None
    m = re.search(r"(20\d\d) Q([1-4])", n)
    if m:
        return f"{m[1]}-Q{m[2]}", (n.replace(m[0], "").strip() or None)
    return None, None

def split_team(team):
    """Comma-separate builders. Newer tabs list names separated only by spaces: pair the words two at a time
    (first + last name) when there are 4+ words and no separators; 1-3 words = one person."""
    t = re.sub(r"\([^)]*\)", " ", team or "")
    t = re.sub(r"\s+", " ", t).strip(" ,;")
    if not t:
        return None
    if re.search(r"[,;+&|/]| and ", t):
        parts = re.split(r"\s*(?:[,;+&|/]| and )\s*", t)
    else:
        w = t.split(" ")
        parts = [" ".join(w[i:i + 2]) for i in range(0, len(w), 2)] if len(w) >= 4 and len(w) % 2 == 0 else [t]
    parts = [p.strip(" @.") for p in parts if len(p.strip(" @.")) >= 2]
    return ", ".join(parts) or None

files = sorted(glob.glob(f"{RAW_VOLUME}/teams/*.xlsx"))
rows = []
for f in files[-1:]:  # newest export only
    for name, d in pd.read_excel(f, sheet_name=None, header=None, dtype=str).items():
        q, ev = tab_quarter(name)
        if not q or d.shape[1] < 2:
            continue
        d = d.fillna("")
        hi = next((i for i in range(min(4, len(d))) if "team" in str(d.iloc[i, 1]).lower()), None)
        if hi is None:
            continue
        hdr = [str(c).strip().lower() for c in d.iloc[hi]]
        cat_i = next((i for i, h in enumerate(hdr) if i >= 2 and re.search(r"categor|theme", h)), None)
        for _, r in d.iloc[hi + 1:].iterrows():
            title = re.sub(r"^\[[^\]]*\]\s*", "", str(r.iloc[0]).strip().split("\n")[0].strip())  # drop '[Search Quality] ' style tags
            title = re.sub(r"\s*\([^)]*https?://[^)]*\)", "", title).strip()  # drop '(for more detail https://...)' notes
            if len(title) < 3 or re.fullmatch(r"(?i)tbd|n/?a|none|-+|\?+", title) or title.lower().startswith("(not going"):
                continue
            raw_team = re.sub(r"\s+", " ", str(r.iloc[1])).strip()
            cat = str(r.iloc[cat_i]).strip() if cat_i is not None else ""
            rows.append((q, ev, title, raw_team or None, split_team(raw_team), cat or None, name.strip()))
sig = pd.DataFrame(rows, columns=["quarter", "event", "title", "team_raw", "team", "category_raw", "tab"])
if len(sig):
    (spark.createDataFrame(sig.astype(object).where(sig.notna(), None),
                           "quarter string, event string, title string, team_raw string, team string, category_raw string, tab string")
     .withColumn("ingested_at", F.current_timestamp())
     .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("bronze_team_signups"))
else:
    print("No the team sign-up sheet export in", f"{RAW_VOLUME}/teams", "- skipping.")
    spark.sql("""CREATE TABLE IF NOT EXISTS bronze_team_signups (quarter STRING, event STRING, title STRING, team_raw STRING,
                 team STRING, category_raw STRING, tab STRING, ingested_at TIMESTAMP)""")
display(spark.sql("SELECT quarter, count(*) AS signups, count(team) AS with_team FROM bronze_team_signups GROUP BY quarter ORDER BY quarter DESC"))

# COMMAND ----------

# DBTITLE 1,Bronze: impact evidence from outside the hackathon (curated CSVs)
# Evidence that a hack had impact outside the hackathon: shipped (PR, Jira epic, launch), adoption (distinct accounts/users),
# reuse by other teams, field demand, awareness (Slack/Confluence). One CSV row per piece of evidence, dropped in raw/evidence/
# (by organizers, hack owners, or a connector search). Template: raw/evidence/_template.csv.
# Columns: quarter, title, project_id (optional; else matched on quarter + title), signal_type, source, evidence_url,
#          description, metric (e.g. distinct_accounts), value, observed_at (yyyy-mm-dd), confirmed (true/false), added_by
import glob
from pyspark.sql import functions as F

EVIDENCE = f"{RAW_VOLUME}/evidence"
SIGNAL_TYPES = ["shipped", "adoption", "reuse", "field_demand", "internal_usage", "awareness"]
files = [f for f in glob.glob(f"{EVIDENCE}/*.csv") if not f.split("/")[-1].startswith("_")]
schema = ("quarter string, title string, project_id string, signal_type string, source string, evidence_url string, "
          "description string, metric string, value double, observed_at date, confirmed boolean, added_by string")
if files:
    ev = (spark.read.option("header", True).option("multiLine", True).option("escape", '"').schema(schema).csv(files)
          .withColumn("signal_type", F.lower(F.trim("signal_type")))
          .withColumn("file", F.col("_metadata.file_name"))
          .withColumn("ingested_at", F.current_timestamp()))
    bad = ev.filter(~F.col("signal_type").isin(SIGNAL_TYPES)).count()
    if bad:
        print(f"{bad} evidence rows have a signal_type outside {SIGNAL_TYPES}; they are loaded but not scored.")
    ev.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("bronze_impact_evidence")
else:
    spark.sql(f"""CREATE OR REPLACE TABLE bronze_impact_evidence ({schema}, file string, ingested_at timestamp)
                  COMMENT 'HackHub bronze: curated impact evidence rows from raw/evidence/*.csv'""")
print(spark.table("bronze_impact_evidence").count(), "curated evidence rows from", len(files), "files")

# COMMAND ----------

# DBTITLE 1,Silver: hack_projects, hack_builders, hack_winners
# MAGIC %sql
# MAGIC -- One row per hack. The project list export wins over the seed, and both win over the Confluence archive copy,
# MAGIC -- when they have the same wiki page or title. event marks side events (e.g. MosaicML x Databricks, ML Team Hackathon).
# MAGIC CREATE OR REPLACE TABLE hack_projects
# MAGIC COMMENT 'HackHub silver: one row per hackathon project (quarter, category, team, wiki, video). Sources: the hackathon project list sheet export, Confluence seed, Confluence archive copy (2017-2023, titles only), the team sign-up sheet sign-ups (fills missing teams; adds not-yet-listed hacks for the newest quarter).'
# MAGIC AS
# MAGIC WITH list AS (
# MAGIC   SELECT quarter, trim(title) AS title, nullif(trim(category), '') AS category, team, video_url, wiki_url,
# MAGIC          regexp_extract(wiki_url, '/pages/(?:edit-v2/)?(\\d+)', 1) AS page_id, 'project_list' AS source, 1 AS prio,
# MAGIC          CAST(NULL AS STRING) AS event
# MAGIC   FROM bronze_project_list
# MAGIC ),
# MAGIC seed AS (
# MAGIC   SELECT quarter, title, category, team, NULL AS video_url,
# MAGIC          CASE WHEN page_id RLIKE '^\\d+$' THEN concat('https://your-company.atlassian.net/wiki/spaces/HACK/pages/', page_id) END AS wiki_url,
# MAGIC          CASE WHEN page_id RLIKE '^\\d+$' THEN page_id END AS page_id, source, 2 AS prio, CAST(NULL AS STRING) AS event
# MAGIC   FROM bronze_seed_projects s
# MAGIC   -- the sheet often links wikis by tiny link or go/ link, so also drop seed rows whose title is already in the sheet
# MAGIC   WHERE NOT EXISTS (SELECT 1 FROM bronze_project_list l WHERE l.quarter = s.quarter
# MAGIC                     AND lower(regexp_replace(l.title, '[^A-Za-z0-9]', '')) = lower(regexp_replace(s.title, '[^A-Za-z0-9]', '')))
# MAGIC ),
# MAGIC archive AS (
# MAGIC   SELECT quarter, title, CAST(NULL AS STRING) AS category, CAST(NULL AS STRING) AS team, CAST(NULL AS STRING) AS video_url,
# MAGIC          concat('https://your-company.atlassian.net/wiki/spaces/HACK/pages/', page_id) AS wiki_url, page_id,
# MAGIC          'confluence_archive' AS source, 3 AS prio, event
# MAGIC   FROM bronze_confluence_archive a
# MAGIC   WHERE NOT EXISTS (SELECT 1 FROM bronze_project_list l WHERE l.quarter = a.quarter
# MAGIC                     AND lower(regexp_replace(l.title, '[^A-Za-z0-9]', '')) = lower(regexp_replace(a.title, '[^A-Za-z0-9]', '')))
# MAGIC ),
# MAGIC u AS (SELECT * FROM list UNION ALL SELECT * FROM seed UNION ALL SELECT * FROM archive),
# MAGIC k AS (
# MAGIC   SELECT *, coalesce(nullif(page_id, ''), concat(quarter, ':', lower(regexp_replace(title, '[^A-Za-z0-9]+', '')))) AS dedup_key FROM u
# MAGIC ),
# MAGIC base AS (
# MAGIC   SELECT sha2(dedup_key, 256) AS project_id, quarter,
# MAGIC          regexp_replace(title, '\\s*-\\s*20\\d\\d Q\\d Hackathon$', '') AS title,
# MAGIC          category, team, video_url, wiki_url, nullif(page_id, '') AS page_id, source, event
# MAGIC   FROM k
# MAGIC   QUALIFY row_number() OVER (PARTITION BY dedup_key ORDER BY prio) = 1
# MAGIC ),
# MAGIC -- the team sign-up sheet sign-ups: names often differ from the final wiki title, so match within the quarter on the normalized title,
# MAGIC -- the part before ':' / ' - ' / '(', or one title starting with / containing the other.
# MAGIC sig AS (
# MAGIC   SELECT row_number() OVER (ORDER BY quarter, tab, title) AS sid, quarter, event, title, team,
# MAGIC          lower(regexp_replace(title, '[^A-Za-z0-9]', '')) AS sk,
# MAGIC          lower(regexp_replace(split(title, '\\s*[:(]|\\s+[-–—]\\s+')[0], '[^A-Za-z0-9]', '')) AS sp
# MAGIC   FROM bronze_team_signups
# MAGIC ),
# MAGIC bk AS (
# MAGIC   SELECT *, lower(regexp_replace(title, '[^A-Za-z0-9]', '')) AS pk,
# MAGIC          lower(regexp_replace(split(title, '\\s*[:(]|\\s+[-–—]\\s+')[0], '[^A-Za-z0-9]', '')) AS pp
# MAGIC   FROM base
# MAGIC ),
# MAGIC m AS (
# MAGIC   SELECT s.sid, b.project_id, s.team AS signup_team,
# MAGIC          CASE WHEN b.pk = s.sk THEN 0 WHEN b.pp = s.sp THEN 1 ELSE 2 END AS how,
# MAGIC          abs(length(b.pk) - length(s.sk)) AS dist
# MAGIC   FROM sig s JOIN bk b
# MAGIC     ON b.quarter = s.quarter
# MAGIC    AND (b.pk = s.sk OR (length(s.sp) >= 5 AND b.pp = s.sp)
# MAGIC         OR (length(b.pp) >= 6 AND instr(s.sk, b.pp) = 1) OR (length(s.sp) >= 6 AND instr(b.pk, s.sp) = 1)
# MAGIC         OR (length(s.sk) >= 8 AND instr(b.pk, s.sk) > 0) OR (length(b.pk) >= 8 AND instr(s.sk, b.pk) > 0))
# MAGIC   QUALIFY row_number() OVER (PARTITION BY s.sid ORDER BY how, dist) = 1
# MAGIC ),
# MAGIC mp AS (SELECT project_id, max_by(signup_team, -(how * 1000 + dist)) AS signup_team FROM m GROUP BY project_id),
# MAGIC -- Unmatched sign-ups become hacks only for the newest quarter in the sheet (submissions still open; earlier quarters come from
# MAGIC -- the project list, and their unmatched sign-ups are mostly teams that renamed or did not submit).
# MAGIC new_signups AS (
# MAGIC   SELECT s.* FROM sig s LEFT ANTI JOIN m USING (sid)
# MAGIC   WHERE s.quarter = (SELECT max(quarter) FROM bronze_team_signups)
# MAGIC   QUALIFY row_number() OVER (PARTITION BY s.quarter, s.sk ORDER BY s.sid) = 1
# MAGIC ),
# MAGIC all_rows AS (
# MAGIC   SELECT b.project_id, b.quarter, b.title, b.category, coalesce(b.team, mp.signup_team) AS team, b.video_url, b.wiki_url,
# MAGIC          b.page_id, b.source, b.event
# MAGIC   FROM base b LEFT JOIN mp USING (project_id)
# MAGIC   UNION ALL
# MAGIC   SELECT sha2(concat('signup:', quarter, ':', sk), 256), quarter, title, CAST(NULL AS STRING), team, CAST(NULL AS STRING),
# MAGIC          CAST(NULL AS STRING), CAST(NULL AS STRING), 'teams_signup', event
# MAGIC   FROM new_signups
# MAGIC )
# MAGIC SELECT project_id, quarter,
# MAGIC   to_date(concat(substr(quarter, 1, 4), '-', lpad(cast((cast(substr(quarter, 7, 1) AS int) - 1) * 3 + 1 AS string), 2, '0'), '-01')) AS quarter_start,
# MAGIC   title, category, team, video_url, wiki_url, page_id, source, event
# MAGIC FROM all_rows;
# MAGIC
# MAGIC CREATE OR REPLACE TABLE hack_builders
# MAGIC COMMENT 'HackHub silver: one row per builder per project, split from the team/participants text.'
# MAGIC AS
# MAGIC SELECT project_id, quarter, trim(regexp_replace(b, '\\(.*?\\)', '')) AS builder_name
# MAGIC FROM hack_projects LATERAL VIEW explode(split(regexp_replace(team, '\\s+and\\s+|;|\\|', ','), ',')) t AS b
# MAGIC WHERE team IS NOT NULL AND trim(regexp_replace(b, '\\(.*?\\)', '')) <> '';
# MAGIC
# MAGIC CREATE OR REPLACE TABLE hack_winners
# MAGIC COMMENT 'HackHub silver: awards per quarter from the winners decks, joined to hack_projects.'
# MAGIC AS
# MAGIC -- Deck titles are often shortened, so match on wiki page, exact normalized title, match_title override, or one title containing the other.
# MAGIC WITH w AS (
# MAGIC   SELECT *, lower(regexp_replace(coalesce(nullif(match_title, ''), title), '[^A-Za-z0-9]', '')) AS k FROM bronze_winners
# MAGIC ),
# MAGIC p AS (SELECT *, lower(regexp_replace(title, '[^A-Za-z0-9]', '')) AS pk FROM hack_projects)
# MAGIC SELECT p.project_id, w.quarter, p.title, w.award, w.place,
# MAGIC        CASE WHEN w.award = 'Honorable mention' THEN false ELSE true END AS is_winner, w.source_url
# MAGIC FROM w JOIN p
# MAGIC   ON p.quarter = w.quarter
# MAGIC  AND (p.page_id = w.page_id OR p.pk = w.k OR (length(w.k) >= 4 AND instr(p.pk, w.k) > 0) OR (length(p.pk) >= 6 AND instr(w.k, p.pk) > 0))
# MAGIC QUALIFY row_number() OVER (PARTITION BY w.quarter, w.title ORDER BY CASE WHEN p.page_id = w.page_id OR p.pk = w.k THEN 0 ELSE 1 END, abs(length(p.pk) - length(w.k))) = 1;
# MAGIC
# MAGIC SELECT (SELECT count(*) FROM hack_projects) AS projects, (SELECT count(*) FROM hack_builders) AS builder_rows,
# MAGIC        (SELECT count(*) FROM hack_winners) AS winner_rows, (SELECT count(*) FROM bronze_winners) AS bronze_winner_rows

# COMMAND ----------

# DBTITLE 1,Gold: AI enrichment (summary, theme, category)
# MAGIC %sql
# MAGIC -- Incremental: only projects not yet enriched (or whose title/team changed) call the LLM.
# MAGIC CREATE TABLE IF NOT EXISTS hack_projects_enriched (
# MAGIC   project_id STRING, input_hash STRING, summary STRING, theme STRING, ai_category STRING,
# MAGIC   audience STRING, keywords ARRAY<STRING>, embedding ARRAY<FLOAT>, enriched_at TIMESTAMP)
# MAGIC COMMENT 'HackHub gold: LLM summary/theme/category and embedding per project. Basis is the title, category and team (wiki body once the Confluence connector is on).';
# MAGIC
# MAGIC MERGE INTO hack_projects_enriched t
# MAGIC USING (
# MAGIC   WITH todo AS (
# MAGIC     SELECT p.project_id, sha2(concat_ws('|', p.title, p.category, p.team), 256) AS input_hash, p.title, p.category, p.team
# MAGIC     FROM hack_projects p
# MAGIC     LEFT ANTI JOIN hack_projects_enriched e
# MAGIC       ON e.project_id = p.project_id AND e.input_hash = sha2(concat_ws('|', p.title, p.category, p.team), 256)
# MAGIC      AND e.theme IS NOT NULL AND e.embedding IS NOT NULL
# MAGIC   ),
# MAGIC   llm AS (
# MAGIC     SELECT *, ai_query(
# MAGIC       'databricks-claude-sonnet-4-6',
# MAGIC       concat(
# MAGIC         'You classify Databricks internal hackathon projects. Use only the information given; do not invent results or metrics. ',
# MAGIC         'Project title: ', title, '. Submitted category: ', coalesce(category, 'not stated'), '. Team: ', coalesce(team, 'not stated'), '. ',
# MAGIC         'Return: summary = one plain sentence on what the project likely does (start with a verb, max 25 words); ',
# MAGIC         'theme = a 1-3 word product theme such as Genie Code, Support tooling, Cost and FinOps, Ontology, Unity Catalog governance, Observability, Spark performance, Dashboards, DABs and CI/CD, Onboarding, Agents and AI Gateway, Lakebase, Streaming; ',
# MAGIC         'ai_category = exactly one of: Halo Feature: Simplicity / Unification, Halo Feature: Speed / Performance, Stability, Reliability, and Security, Eng Productivity, Cost Efficiency, Trials / New User Experience, Building with more ML, Special Category; ',
# MAGIC         'audience = Customers, Engineers, Support, Field or Internal (all employees); keywords = 3-6 lowercase search keywords.'),
# MAGIC       responseFormat => 'STRUCT<r: STRUCT<summary: STRING, theme: STRING, ai_category: STRING, audience: STRING, keywords: ARRAY<STRING>>>',
# MAGIC       failOnError => false) AS out
# MAGIC     FROM todo
# MAGIC   ),
# MAGIC   parsed AS (
# MAGIC     SELECT project_id, input_hash, title,
# MAGIC            from_json(out.result, 'summary STRING, theme STRING, ai_category STRING, audience STRING, keywords ARRAY<STRING>') AS r
# MAGIC     FROM llm WHERE out.errorMessage IS NULL
# MAGIC   )
# MAGIC   SELECT project_id, input_hash, r.summary, r.theme, r.ai_category, r.audience, r.keywords,
# MAGIC          ai_query('databricks-gte-large-en', concat(title, '. ', r.summary, ' Theme: ', r.theme)) AS embedding,
# MAGIC          current_timestamp() AS enriched_at
# MAGIC   FROM parsed
# MAGIC ) s
# MAGIC ON t.project_id = s.project_id
# MAGIC WHEN MATCHED THEN UPDATE SET *
# MAGIC WHEN NOT MATCHED THEN INSERT *;
# MAGIC
# MAGIC -- The LLM sometimes varies case ("Support Tooling" vs "Support tooling"): keep the most common spelling.
# MAGIC MERGE INTO hack_projects_enriched t
# MAGIC USING (
# MAGIC   SELECT lower(theme) AS k, max_by(theme, c) AS canon
# MAGIC   FROM (SELECT theme, count(*) AS c FROM hack_projects_enriched GROUP BY theme) GROUP BY lower(theme)
# MAGIC ) m
# MAGIC ON lower(t.theme) = m.k AND t.theme <> m.canon
# MAGIC WHEN MATCHED THEN UPDATE SET theme = m.canon;
# MAGIC
# MAGIC SELECT count(*) AS enriched, count(embedding) AS with_embedding, count(DISTINCT theme) AS themes FROM hack_projects_enriched

# COMMAND ----------

# DBTITLE 1,Gold: similar hacks (cosine similarity on embeddings)
# MAGIC %sql
# MAGIC -- gte-large embeddings are NOT unit length (dot products of 150-530 observed), so normalize first.
# MAGIC CREATE OR REPLACE TABLE hack_similar_pairs
# MAGIC COMMENT 'HackHub gold: pairs of projects with cosine similarity >= 0.76 on their embeddings (project_a sorts before project_b). same_quarter marks overlap candidates; cross-quarter pairs feed lineage.'
# MAGIC AS
# MAGIC WITH e AS (
# MAGIC   SELECT project_id, quarter, title, theme,
# MAGIC          transform(embedding, x -> x / sqrt(aggregate(embedding, 0D, (acc, v) -> acc + v * v))) AS embedding
# MAGIC   FROM hack_projects_enriched JOIN hack_projects USING (project_id)
# MAGIC ),
# MAGIC pairs AS (
# MAGIC   SELECT a.project_id AS project_a, b.project_id AS project_b, a.title AS title_a, b.title AS title_b,
# MAGIC          a.quarter AS quarter_a, b.quarter AS quarter_b, a.theme AS theme_a, b.theme AS theme_b,
# MAGIC          aggregate(zip_with(a.embedding, b.embedding, (x, y) -> x * y), 0D, (acc, v) -> acc + v) AS similarity
# MAGIC   FROM e a JOIN e b ON a.project_id < b.project_id
# MAGIC )
# MAGIC SELECT *, quarter_a = quarter_b AS same_quarter FROM pairs WHERE similarity >= 0.76;  -- spot-checked 2026-12-12: pairs above 0.76 were real overlaps (support case factories, Genie collaboration, Neon signup)
# MAGIC
# MAGIC SELECT same_quarter, count(*) AS pairs, round(min(similarity), 3) AS min_sim, round(max(similarity), 3) AS max_sim
# MAGIC FROM hack_similar_pairs GROUP BY same_quarter

# COMMAND ----------

# DBTITLE 1,Gold: merge recommendations per quarter and theme
# MAGIC %sql
# MAGIC -- One LLM call per (quarter, theme) with 3+ hacks: which hacks overlap (same problem) or complement (fit together), and how to merge them.
# MAGIC CREATE OR REPLACE TABLE hack_merge_recommendations
# MAGIC COMMENT 'HackHub gold: LLM merge advice per quarter and theme. groups[].relation is overlap or complement; project titles match hack_projects.title.'
# MAGIC AS
# MAGIC WITH t AS (
# MAGIC   SELECT p.quarter, e.theme, count(*) AS n,
# MAGIC          concat_ws('\n', collect_list(concat('- ', p.title, ' (team: ', coalesce(p.team, 'n/a'), '): ', e.summary))) AS hacks
# MAGIC   FROM hack_projects p JOIN hack_projects_enriched e USING (project_id)
# MAGIC   GROUP BY p.quarter, e.theme HAVING count(*) >= 3
# MAGIC ),
# MAGIC llm AS (
# MAGIC   SELECT quarter, theme, n, ai_query('databricks-claude-sonnet-4-6',
# MAGIC     concat('These Databricks hackathon projects from ', quarter, ' share the theme "', theme, '":\n', hacks, '\n\n',
# MAGIC            'Find groups of 2-5 projects that either overlap (solve the same problem; merge into one) or complement each other (different parts of one larger product). ',
# MAGIC            'Leave out projects that fit no group. Use the exact project titles. For each group give: relation (overlap or complement), ',
# MAGIC            'combined_name (a short name for the merged product), rationale (one sentence), merge_plan (2-3 concrete steps, one sentence each, joined with " / "). ',
# MAGIC            'Return an empty list if no group is convincing.'),
# MAGIC     responseFormat => 'STRUCT<r: STRUCT<groups: ARRAY<STRUCT<relation: STRING, combined_name: STRING, projects: ARRAY<STRING>, rationale: STRING, merge_plan: STRING>>>>',
# MAGIC     failOnError => false) AS out
# MAGIC   FROM t
# MAGIC )
# MAGIC SELECT quarter, theme, n AS hacks_in_theme, g.relation, g.combined_name, g.projects, g.rationale, g.merge_plan, current_timestamp() AS generated_at
# MAGIC FROM llm
# MAGIC LATERAL VIEW explode(from_json(out.result, 'groups ARRAY<STRUCT<relation: STRING, combined_name: STRING, projects: ARRAY<STRING>, rationale: STRING, merge_plan: STRING>>').groups) x AS g
# MAGIC WHERE out.errorMessage IS NULL AND size(g.projects) >= 2;
# MAGIC
# MAGIC SELECT quarter, theme, relation, combined_name, size(projects) AS n_projects FROM hack_merge_recommendations ORDER BY quarter DESC, theme

# COMMAND ----------

# DBTITLE 1,Gold: lineage across quarters and impact score
# MAGIC %sql
# MAGIC -- A later hack continues an earlier one when the two are similar (>= 0.76) and share a builder; an idea is picked up again
# MAGIC -- when a different team builds something very similar (>= 0.84). Spot-checked on 1,600 hacks: pairs at 0.79-0.83 were often only loosely related
# MAGIC -- (e.g. two unrelated bots); pairs >= 0.84 were real (the same idea rebuilt in a later quarter).
# MAGIC CREATE OR REPLACE TABLE hack_lineage
# MAGIC COMMENT 'HackHub gold: earlier hack -> later hack in a later quarter, with evidence (similarity, shared builders).'
# MAGIC AS
# MAGIC WITH pairs AS (
# MAGIC   SELECT CASE WHEN quarter_a < quarter_b THEN project_a ELSE project_b END AS from_project,
# MAGIC          CASE WHEN quarter_a < quarter_b THEN project_b ELSE project_a END AS to_project, similarity
# MAGIC   FROM hack_similar_pairs WHERE NOT same_quarter
# MAGIC ),
# MAGIC shared AS (
# MAGIC   SELECT a.project_id AS from_project, b.project_id AS to_project, collect_set(a.builder_name) AS shared_builders
# MAGIC   FROM hack_builders a JOIN hack_builders b
# MAGIC     ON lower(a.builder_name) = lower(b.builder_name) AND a.quarter < b.quarter
# MAGIC   GROUP BY 1, 2
# MAGIC )
# MAGIC SELECT coalesce(p.from_project, s.from_project) AS from_project, coalesce(p.to_project, s.to_project) AS to_project,
# MAGIC        pf.title AS from_title, pf.quarter AS from_quarter, pt.title AS to_title, pt.quarter AS to_quarter,
# MAGIC        round(p.similarity, 3) AS similarity, coalesce(s.shared_builders, array()) AS shared_builders,
# MAGIC        CASE WHEN p.similarity IS NOT NULL AND s.shared_builders IS NOT NULL THEN 'continued by the same team'
# MAGIC             WHEN p.similarity >= 0.84 THEN 'idea picked up again'
# MAGIC             ELSE 'same builders, new idea' END AS link_type
# MAGIC FROM pairs p FULL OUTER JOIN shared s ON p.from_project = s.from_project AND p.to_project = s.to_project
# MAGIC JOIN hack_projects pf ON pf.project_id = coalesce(p.from_project, s.from_project)
# MAGIC JOIN hack_projects pt ON pt.project_id = coalesce(p.to_project, s.to_project)
# MAGIC WHERE (p.similarity IS NOT NULL AND s.shared_builders IS NOT NULL) OR p.similarity >= 0.84 OR s.shared_builders IS NOT NULL;
# MAGIC
# MAGIC -- Impact score v1 (placeholder until Jira/GitHub/launch signals are wired in; see wiki "Gaps to resolve early").
# MAGIC -- Award: 1st 50, 2nd 45, 3rd 40, other award 30, honorable mention 15.
# MAGIC -- Follow-on: +25 if continued by the same team, plus +10 per later hack by another team that picked up the idea (max 30).
# MAGIC CREATE OR REPLACE TABLE hack_impact
# MAGIC COMMENT 'HackHub gold: impact score v1 per project = award points + follow-on points, with the evidence. Placeholder definition; not yet agreed with organizers.'
# MAGIC AS
# MAGIC WITH award AS (
# MAGIC   SELECT project_id, max(CASE place WHEN 1 THEN 50 WHEN 2 THEN 45 WHEN 3 THEN 40 ELSE CASE WHEN is_winner THEN 30 ELSE 15 END END) AS award_points,
# MAGIC          concat_ws('; ', collect_set(award)) AS awards, max(is_winner) AS is_winner
# MAGIC   FROM hack_winners GROUP BY project_id
# MAGIC ),
# MAGIC follow AS (
# MAGIC   SELECT from_project AS project_id,
# MAGIC          max(CASE WHEN link_type = 'continued by the same team' THEN 25 ELSE 0 END)
# MAGIC            + least(30, 10 * count_if(link_type = 'idea picked up again')) AS follow_points,
# MAGIC          concat_ws('; ', collect_set(CASE WHEN link_type <> 'same builders, new idea' THEN concat(link_type, ': ', to_title, ' (', to_quarter, ')') END)) AS follow_on
# MAGIC   FROM hack_lineage GROUP BY from_project
# MAGIC )
# MAGIC SELECT p.project_id, p.quarter, p.title, coalesce(a.is_winner, false) AS is_winner, a.awards,
# MAGIC        coalesce(a.award_points, 0) AS award_points, coalesce(f.follow_points, 0) AS follow_points,
# MAGIC        coalesce(a.award_points, 0) + coalesce(f.follow_points, 0) AS impact_score, nullif(f.follow_on, '') AS follow_on
# MAGIC FROM hack_projects p LEFT JOIN award a USING (project_id) LEFT JOIN follow f USING (project_id);
# MAGIC
# MAGIC SELECT link_type, from_title, from_quarter, to_title, to_quarter, similarity, shared_builders FROM hack_lineage ORDER BY link_type, similarity DESC

# COMMAND ----------

# DBTITLE 1,Gold: impact evidence (outside-hackathon signals + derived hackathon signals)
# MAGIC %sql
# MAGIC -- One row per piece of impact evidence. origin = 'curated' rows come from raw/evidence/*.csv (only confirmed ones should be trusted);
# MAGIC -- origin = 'derived' rows are built here from awards and later hackathon projects, so every hack's evidence is in one place.
# MAGIC -- Curated rows are matched to a hack by project_id, else by quarter + title (exact, or one title starting with the other).
# MAGIC CREATE OR REPLACE TABLE hack_impact_evidence
# MAGIC COMMENT 'HackHub gold: impact evidence per hack. signal_type: shipped, adoption, reuse, field_demand, internal_usage, awareness (outside the hackathon) or award, continued, idea_reused (derived from hackathon data). outside_hackathon = true for curated signals.'
# MAGIC AS
# MAGIC WITH p AS (SELECT project_id, quarter, title, lower(regexp_replace(title, '[^A-Za-z0-9]', '')) AS pk FROM hack_projects),
# MAGIC cur AS (
# MAGIC   SELECT e.*, lower(regexp_replace(e.title, '[^A-Za-z0-9]', '')) AS ek, monotonically_increasing_id() AS rid
# MAGIC   FROM bronze_impact_evidence e
# MAGIC ),
# MAGIC cur_matched AS (
# MAGIC   SELECT c.*, p.project_id AS matched_id
# MAGIC   FROM cur c LEFT JOIN p
# MAGIC     ON p.project_id = c.project_id
# MAGIC     OR (c.project_id IS NULL AND p.quarter = c.quarter
# MAGIC         AND (p.pk = c.ek OR (length(c.ek) >= 8 AND instr(p.pk, c.ek) = 1) OR (length(p.pk) >= 8 AND instr(c.ek, p.pk) = 1)))
# MAGIC   QUALIFY row_number() OVER (PARTITION BY c.rid ORDER BY CASE WHEN p.project_id = c.project_id OR p.pk = c.ek THEN 0 ELSE 1 END) = 1
# MAGIC ),
# MAGIC curated AS (
# MAGIC   SELECT matched_id AS project_id, quarter, title, signal_type, source, evidence_url, description, metric, value, observed_at,
# MAGIC          coalesce(confirmed, false) AS confirmed, added_by, 'curated' AS origin, true AS outside_hackathon,
# MAGIC          CASE WHEN matched_id IS NULL THEN 'unmatched: check quarter/title' END AS match_note
# MAGIC   FROM cur_matched
# MAGIC ),
# MAGIC awards AS (
# MAGIC   SELECT w.project_id, w.quarter, w.title, 'award' AS signal_type, 'winners deck' AS source, w.source_url AS evidence_url,
# MAGIC          w.award AS description, 'award' AS metric, CAST(1 AS DOUBLE) AS value, CAST(NULL AS DATE) AS observed_at,
# MAGIC          true AS confirmed, 'hackhub pipeline' AS added_by, 'derived' AS origin, false AS outside_hackathon, CAST(NULL AS STRING) AS match_note
# MAGIC   FROM hack_winners w
# MAGIC ),
# MAGIC later AS (
# MAGIC   SELECT l.from_project AS project_id, l.from_quarter AS quarter, l.from_title AS title,
# MAGIC          CASE WHEN l.link_type = 'continued by the same team' THEN 'continued' ELSE 'idea_reused' END AS signal_type,
# MAGIC          'later hackathon' AS source, t.wiki_url AS evidence_url,
# MAGIC          concat(l.link_type, ': ', l.to_title, ' (', l.to_quarter, ')',
# MAGIC                 CASE WHEN size(l.shared_builders) > 0 THEN concat('; shared builders: ', array_join(l.shared_builders, ', ')) ELSE '' END) AS description,
# MAGIC          'similarity' AS metric, CAST(l.similarity AS DOUBLE) AS value, CAST(NULL AS DATE) AS observed_at,
# MAGIC          true AS confirmed, 'hackhub pipeline' AS added_by, 'derived' AS origin, false AS outside_hackathon, CAST(NULL AS STRING) AS match_note
# MAGIC   FROM hack_lineage l LEFT JOIN hack_projects t ON t.project_id = l.to_project
# MAGIC   WHERE l.link_type IN ('continued by the same team', 'idea picked up again')
# MAGIC )
# MAGIC SELECT sha2(concat_ws('|', origin, coalesce(project_id, ''), signal_type, coalesce(evidence_url, ''), coalesce(description, ''), coalesce(metric, '')), 256) AS evidence_id,
# MAGIC        *, current_timestamp() AS built_at
# MAGIC FROM (SELECT * FROM curated UNION ALL SELECT * FROM awards UNION ALL SELECT * FROM later);
# MAGIC
# MAGIC -- Per-hack roll-up for the app, dashboard and Genie: outside-hackathon signals count only when confirmed.
# MAGIC CREATE OR REPLACE VIEW v_hack_impact_evidence
# MAGIC COMMENT 'HackHub: impact evidence per hack. outside_* columns count confirmed curated evidence (shipped, adoption, reuse, field demand, internal usage, awareness).'
# MAGIC AS
# MAGIC SELECT p.project_id, p.quarter, p.title,
# MAGIC        count_if(e.outside_hackathon AND e.confirmed) AS outside_signals,
# MAGIC        count_if(e.outside_hackathon AND NOT e.confirmed) AS unconfirmed_signals,
# MAGIC        max(e.outside_hackathon AND e.confirmed AND e.signal_type = 'shipped') AS shipped,
# MAGIC        max(CASE WHEN e.outside_hackathon AND e.confirmed AND e.metric = 'distinct_accounts' THEN e.value END) AS distinct_accounts,
# MAGIC        max(CASE WHEN e.outside_hackathon AND e.confirmed AND e.metric = 'distinct_teams' THEN e.value END) AS distinct_teams,
# MAGIC        max(CASE WHEN e.outside_hackathon AND e.confirmed AND e.metric = 'distinct_users' THEN e.value END) AS distinct_users,
# MAGIC        count_if(e.signal_type = 'award') AS awards,
# MAGIC        count_if(e.signal_type IN ('continued', 'idea_reused')) AS later_hacks,
# MAGIC        concat_ws('; ', collect_list(CASE WHEN e.outside_hackathon AND e.confirmed THEN concat(e.signal_type, ' (', e.source, '): ', coalesce(e.description, e.evidence_url)) END)) AS outside_evidence
# MAGIC FROM hack_projects p LEFT JOIN hack_impact_evidence e USING (project_id)
# MAGIC GROUP BY p.project_id, p.quarter, p.title;
# MAGIC
# MAGIC SELECT origin, signal_type, count(*) AS rows, count(DISTINCT project_id) AS hacks, count_if(project_id IS NULL) AS unmatched
# MAGIC FROM hack_impact_evidence GROUP BY origin, signal_type ORDER BY origin, signal_type

# COMMAND ----------

# DBTITLE 1,Serving views for the app, agent and dashboard
# MAGIC %sql
# MAGIC -- Slack: user IDs are filled when known (no Slack bot token yet); otherwise the app links to #hackathon (<HACKATHON_CHANNEL_ID>).
# MAGIC CREATE TABLE IF NOT EXISTS builder_slack (builder_name STRING, slack_user_id STRING)
# MAGIC COMMENT 'HackHub: builder name -> Slack user ID. Filled manually or by a future Slack lookup job.';
# MAGIC MERGE INTO builder_slack t USING (SELECT 'Jane Doe' AS builder_name, 'U00000000' AS slack_user_id) s  -- example; load your own mapping
# MAGIC ON t.builder_name = s.builder_name WHEN NOT MATCHED THEN INSERT *;
# MAGIC
# MAGIC CREATE OR REPLACE VIEW v_hack_catalog
# MAGIC COMMENT 'HackHub: one row per hackathon project with AI summary, theme, awards, impact score and follow-on work. Main table for search.'
# MAGIC AS
# MAGIC SELECT p.project_id, p.quarter, p.quarter_start, p.title,
# MAGIC        coalesce(p.category, e.ai_category) AS category, p.category IS NULL AS category_inferred,
# MAGIC        e.theme, e.summary, e.audience, e.keywords, p.team, p.wiki_url, p.video_url,
# MAGIC        i.is_winner, i.awards, i.impact_score, i.award_points, i.follow_points, i.follow_on,
# MAGIC        w.has_award, p.source, p.event
# MAGIC FROM hack_projects p
# MAGIC JOIN hack_projects_enriched e USING (project_id)
# MAGIC JOIN hack_impact i USING (project_id)
# MAGIC LEFT JOIN (SELECT project_id, true AS has_award FROM hack_winners GROUP BY project_id) w USING (project_id);
# MAGIC
# MAGIC CREATE OR REPLACE VIEW v_hack_builders
# MAGIC COMMENT 'HackHub: builders per project with a Slack link (DM when the Slack user ID is known, else the #hackathon channel).'
# MAGIC AS
# MAGIC SELECT b.project_id, b.quarter, b.builder_name, s.slack_user_id,
# MAGIC        CASE WHEN s.slack_user_id IS NOT NULL THEN concat('https://your-workspace.slack.com/team/', s.slack_user_id)
# MAGIC             ELSE 'https://your-workspace.slack.com/archives/<HACKATHON_CHANNEL_ID>' END AS slack_url
# MAGIC FROM hack_builders b LEFT JOIN builder_slack s ON lower(s.builder_name) = lower(b.builder_name);
# MAGIC
# MAGIC SELECT quarter, count(*) AS projects, count_if(is_winner) AS winners, count_if(follow_on IS NOT NULL) AS with_follow_on,
# MAGIC        count_if(category_inferred) AS category_inferred
# MAGIC FROM v_hack_catalog GROUP BY quarter ORDER BY quarter
