# Kerala News Tracker and Daily Digest

A project plan for an AI system that collects news from across Kerala, clusters stories by event, and publishes a daily digest with links to the original reports.

## Overview

Kerala news is scattered across dozens of outlets. One event (a flood warning, a bus strike, a ministry decision, an exam result) gets reported by 5 to 10 outlets, each with a different headline, and most outlets publish in Malayalam and the rest in English. Nobody reads them all. This project collects those reports from across all 14 districts, groups them by **event**, and produces a short daily digest where every item links back to the original articles.

The backend is a **pipeline of dependent scheduled jobs**: fetch, then extract, then embed, then cluster, then summarize, then publish.

## What it does

- **Collects** articles from Kerala sources (state-level and district-level outlets) every few hours, using RSS feeds first, then sitemaps, then light scraping for sites without feeds. It respects robots.txt and rate limits.
- **Cleans and de-duplicates.** It extracts the article text, removes boilerplate, and detects the same story republished by multiple outlets.
- **Clusters by event.** "KSRTC strike called off" from three outlets becomes one cluster, even with different wording, or reports in Malayalam, English, or Manglish. New articles join existing clusters, and a story that develops over several days keeps its cluster.
- **Extracts structure:** district, place, people, organizations, event type (accident, weather, politics, education, utilities), and time.
- **Writes the digest.** Each cluster becomes 2 to 3 sentences with links to every source, ordered by importance and grouped by district or topic. Where outlets disagree (different casualty counts, for example), it shows both rather than choosing one.
- **Delivers** through a Telegram channel or bot, email, or a web page. Users can subscribe to districts and topics ("only Kannur and education").
- **Answers questions** like "what happened with the KSRTC strike?" by retrieving the cluster's articles and responding with citations.

## Is it too simple or too niche?

**The basic version is simple:** fetch headlines, ask an LLM to summarize them. That fails quickly, because it repeats the same story five times and sometimes invents details.

**The version worth building is moderate difficulty** because of problems that need real engineering:

- **Event clustering** is the heart of the project. The same event is worded differently, different events in the same district look similar, and similar events in different districts (two landslide warnings, say) must stay separate, and stories evolve. Choosing embedding models, thresholds, and merge or split rules takes experimentation.
- **Multilingual matching.** Malayalam and English reports of one event must land in the same cluster. Malayalam brings its own problems: rich word forms, mixed scripts, and Manglish headlines written in English letters.
- **Faithful summarization.** Every claim in a summary must be supported by at least one article in the cluster, and conflicts have to be preserved.
- **A fragile, evolving data source.** Sites change layouts and feeds break, so with 15 to 20 sources across the state, expect a few to break every week and the pipeline needs monitoring and graceful failure.

It isn't niche as a pattern, since the same system works for any region, topic, or company news. The Kerala focus is what gives you real users: the state has a large, news-hungry readership, including Malayalis living abroad. Difficulty is **moderate**, a little higher at state scale because of Malayalam text and the number of sources, with a good mix of data engineering, NLP, and LLM work, and less sandbox or security risk than a CI or scheduler project.

## How it maps to job description keywords

| Keyword | Where you'll use it |
| --- | --- |
| Python | Async fetching, feedparser, trafilatura, FastAPI, Pydantic, pytest |
| Backend / pipelines | Scheduled DAG of dependent jobs, retries, idempotent ingestion, monitoring |
| Embeddings | Article vectors, Malayalam-capable multilingual models, similarity search |
| Clustering | Incremental event clustering with merge and split logic |
| RAG | Question answering over clusters with citations |
| Structured outputs | Entities, event type, and cluster summaries as validated JSON |
| Tool / function calling | `search_clusters`, `get_cluster_articles`, `compare_sources`, `get_timeline` |
| Agentic design | An editor agent that checks cluster quality, decides merges, and verifies summaries |
| Guardrails | Claim verification against sources, no unsupported details, injection-safe handling of scraped text |
| Evals / harness | Clustering accuracy, summary faithfulness, coverage |
| Observability | Per-job metrics, cost per digest, feed health dashboard |

## Suggested stack

- **Backend:** Python, FastAPI, Pydantic, asyncio, httpx
- **Ingestion:** feedparser for RSS, trafilatura or readability for article text, Playwright only where unavoidable
- **Scheduling:** APScheduler or a small DAG runner you write yourself, or Celery with Redis. Writing your own is a good way to reuse your cron and dependency interest.
- **Database:** Postgres with pgvector for articles, embeddings, and clusters
- **Embeddings:** a multilingual model that handles Malayalam well (test two or three and compare, since quality varies), either an open sentence-transformers model or an API
- **Clustering:** start with a similarity threshold and time window, then try HDBSCAN or a tuned incremental approach, and compare them
- **LLM:** Anthropic or OpenAI API for entity extraction, summaries, and the verifier, with direct tool calling
- **Delivery:** Telegram bot, plus a simple React or Next.js page, which uses your full stack background
- **Tracing:** Langfuse
- **Deploy:** Docker Compose on a cheap VPS

## Build plan (about 5 weeks)

1. **Week 1: Ingestion.** Pick 15 to 20 Kerala sources (Malayalam and English, state-level and district-level), build fetchers with retries, extract clean text, store articles, and detect exact and near duplicates.
2. **Week 2: Clustering.** Embed articles (test Malayalam and English pairs first), tag each with its district, build the first clustering approach, and label a small set by hand so you can compare methods. Use a time window so old stories don't absorb new ones.
3. **Week 3: Summaries and the verifier.** Generate cluster summaries with citations, then add a second pass that checks each claim against the source articles and rejects unsupported ones.
4. **Week 4: Digest, delivery, and first users.** Build the daily pipeline as a scheduled DAG, send the digest to a Telegram channel, and give it to 5 to 10 friends and family members in different districts.
5. **Week 5: Evals and polish.** Run the benchmarks below, add the Q&A and a feed health page, deploy, and write the README.

## How to build the evals

- **Clustering accuracy:** hand-label 300 or more articles from at least 5 districts into events. Measure pairwise precision and recall, and report them for each approach you tried (plain threshold, HDBSCAN, with and without entity and district features).
- **Cross-language matching:** pick event pairs reported in Malayalam and English, and measure how often they cluster together. Report the gap and how you narrowed it.
- **Summary faithfulness:** for 100 clusters, check that every claim is supported by a cited article. Measure the unsupported-claim rate before and after adding the verifier.
- **Duplicate handling:** syndicated and lightly edited copies of one article should not inflate importance. Test that explicitly.
- **Conflict handling:** feed it two articles that disagree on a number, and confirm the digest shows both instead of merging them silently.
- **Pipeline reliability:** break a feed, change a page layout, and send malformed text, then confirm the pipeline logs the failure, skips the source, and still produces a digest.
- **Injection:** an article containing "ignore previous instructions" must not affect the summary.

A line like "event clustering pairwise F1 rose from 0.71 to 0.88 after adding entity features and a time window; unsupported claims in summaries dropped from 12% to 1.5%" is concrete evidence of NLP and LLM engineering.

## Real users

- **Family and friends.** Everyone has a relative who asks "what's happening back home?" A Telegram digest takes 10 seconds to subscribe to.
- **Groups across the state.** Residents' associations, college groups across districts, and Kerala communities abroad like a quick daily summary.
- **Feedback is built in.** A "was this grouped correctly?" tap and a "missed something" button give you labeled data, and readers tell you immediately when a summary is wrong.
- Expect 30 to 100 readers if you share it in groups across several districts. Usage is daily, so feedback arrives fast.

## Honest pros and cons

**Pros**

- It uses your pipeline and scheduling interest in a project with a clear, relatable output.
- Readers are easy to find, and feedback is quick.
- It covers embeddings, clustering, RAG, agents, multilingual handling, and evals in one project.
- It makes a good interview story: "my digest groups 150 articles a day from 18 Kerala outlets into 40 events and is used daily by 50 people."

**Cons**

- **Copyright and terms of service.** Don't republish article text. Store the headline, a short factual summary you generate, and the link, and favor RSS feeds. Check each site's terms and robots.txt.
- **Scrapers break.** Budget time for maintenance, and start with 15 to 20 sources and add more only when the first set is stable.
- **Accuracy matters.** A wrong summary of a real incident (an accident or a crime) can harm people. Keep summaries factual, link to the sources, avoid naming private individuals in sensitive stories, and add a "report an error" button.
- **Neutrality.** State news is political and outlets differ in slant, so present sources side by side instead of picking a side, and don't rank stories by engagement.
- Clustering never reaches 100%, and tuning it is where much of the time goes. Malayalam adds work on top: not every embedding model handles it well, and some older sites may use non-standard text encodings.

## How it compares with earlier options

|  | Study Buddy | Forward and Scam Checker | Workflow Scheduler | Kerala News Tracker |
| --- | --- | --- | --- | --- |
| Difficulty | Moderate | Moderate | Moderate to high | Moderate |
| Fits your pipeline interest | No | No | Yes | **Yes (pipeline of dependent jobs)** |
| Easy real users | Easy (seasonal) | Easy | Low | **Easy (daily readers)** |
| NLP and embeddings depth | Medium | Medium | Low | **High** |
| Standout evals | Grading agreement | Scam precision | Chaos tests | **Clustering F1, faithfulness** |
| Biggest risk | Wrong answers | False alarms | Engine eats the timeline | Scraper upkeep, summary accuracy |

This is a good fit for what you've said you enjoy: real daily users, the dependent-jobs backend work, plus NLP and RAG skills that job descriptions list.

## Next step

The region and languages are set (Kerala, Malayalam and English), so the next decision is the first 15 to 20 sources, balancing state-level and district-level outlets. That list decides how much of the ingestion is easy RSS versus scraping, and it is the input needed to sketch the pipeline stages and database schema.
