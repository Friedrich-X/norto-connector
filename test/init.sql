-- A small sample ERP (German table names, as in many customer systems). The tables also hold data Norto must
-- never see (IBAN, revenue, purchase price). The login norto_read may only read the three views.

CREATE TABLE lieferanten (nr text PRIMARY KEY, name text, land text, ust_id text, ort text, gesperrt int, iban text, umsatz numeric);
INSERT INTO lieferanten VALUES
  ('70012', '  Folien AG  ',     'DEU', 'DE123456789', 'Augsburg', 0, 'DE89370400440532013000', 1250000),
  ('70013', 'Kartonwerk GmbH',   'AUT', 'ATU12345678', 'Linz',     0, 'AT611904300234573201',    480000),
  ('70014', 'Leimfabrik Huber',  'D',   NULL,          'Ulm',      1, 'DE02120300000000202051',   35000),
  ('70015', 'Druckfarben Ltd.',  NULL,  NULL,          'Leeds',    0, 'GB33BUKB20201555555555',   90000);

CREATE TABLE artikel (nr text PRIMARY KEY, bezeichnung text, gruppe text, einheit text, einkaufspreis numeric);
INSERT INTO artikel VALUES
  ('A-100', 'PE-Folie 50my transparent', 'FOLIE',  'KG',  2.35),
  ('A-200', 'Wellpappe 3-wellig',        'KARTON', 'QM',  0.48),
  ('A-300', 'Dispersionsleim',           'LEIM',   'KG',  4.10);

CREATE TABLE bezugsquellen (artikel text, lieferant text, rolle text, lief_artikelnr text, preis numeric);
INSERT INTO bezugsquellen VALUES
  ('A-100', '70012', 'primary',   'FA-PE50', 2.35),
  ('A-200', '70013', 'primary',   'KW-3W',   0.48),
  ('A-300', '70014', 'secondary', NULL,      4.10);

CREATE VIEW norto_suppliers AS
  SELECT nr AS erp_number, name, land AS country_code, ust_id AS vat_id, ort AS city, gesperrt AS blocked FROM lieferanten;
CREATE VIEW norto_materials AS
  SELECT nr AS article_number, bezeichnung AS name, gruppe AS material_group, einheit AS unit FROM artikel;
CREATE VIEW norto_sources AS
  SELECT artikel AS article_number, lieferant AS erp_number, rolle AS role, lief_artikelnr AS supplier_article_number FROM bezugsquellen;

CREATE ROLE norto_read LOGIN PASSWORD 'read-only';
GRANT SELECT ON norto_suppliers, norto_materials, norto_sources TO norto_read;
