-- Hand-checked redirect titles per company for the Wikipedia attention source.
-- The first load (2026-12-10) chose redirects by traffic and also picked up
-- titles that are not the company ("Move fast and break things (motto)",
-- "Microsoft logo", "Ian Wright (engineer)", "Symantec Security",
-- "HP Associates"). Only former names and spelling variants are listed here.
-- STAGE keeps every row already loaded (lineage); the DWH sums only the
-- article itself and the titles listed here.
BEGIN;

ALTER TABLE dwh.dim_stock ADD COLUMN wikipedia_redirects text[] NOT NULL DEFAULT '{}';
UPDATE dwh.dim_stock SET wikipedia_redirects = r.titles
  FROM (VALUES
    ('AAPL', ARRAY['Apple Computer', 'Apple Computer, Inc.', 'Apple Inc', 'Apple inc.', 'Apple, Inc.', 'Apple, Inc',
                   'Apple (company)', 'Apple.com']),
    ('AMZN', ARRAY['Amazon.com', 'Amazon.com, Inc.']),
    ('AVGO', ARRAY['Broadcom Inc.', 'Broadcom Inc', 'Avago Technologies']),
    ('GOOGL', ARRAY['Alphabet Inc']),
    ('META', ARRAY['Facebook, Inc.', 'Facebook Inc.', 'Meta Platforms, Inc.']),
    ('MSFT', ARRAY['Microsoft Corporation', 'Microsoft Corp.']),
    ('MU', ARRAY['Micron Technology, Inc.']),
    ('NVDA', ARRAY['Nvidia Corporation', 'NVIDIA']),
    ('TSLA', ARRAY['Tesla Motors', 'Tesla Inc.', 'Tesla Motors, Inc.']),
    ('TSM', ARRAY['Taiwan Semiconductor Manufacturing Company', 'Taiwan Semiconductor Manufacturing Company Limited',
                  'Tsmc'])
  ) AS r (ticker, titles)
 WHERE dim_stock.ticker = r.ticker;

INSERT INTO etl.schema_migration (version) VALUES ('008_wikipedia_redirect_list');
COMMIT;
