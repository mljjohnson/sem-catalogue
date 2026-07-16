"""Editorial brand/product mentions pipeline.

Discrete vertical slice — catalogues brand/product mentions in editorial
text (paragraphs, FAQs, card review prose, tables), complementing the
component catalogue (cards/tables/CTAs) built by the extraction engines.

Modules:
  scrapy_local     — runs the innovate-scrapy organic extraction engine
                     in-process against HTML from our own fetch stack
  blocks           — flattens Scrapy structured_content into matchable segments
  lexicon          — deterministic alias matching against the products table
  llm_pass         — LLM sweep for mentions the lexicon doesn't know
  extract_mentions — orchestrator
"""
