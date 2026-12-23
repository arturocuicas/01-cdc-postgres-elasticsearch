-- Seed data: shows up in Kafka as snapshot events (op = "r")
INSERT INTO products (name, description, price) VALUES
  ('Mechanical keyboard', 'Brown switches, US layout', 89.90),
  ('Monitor 27"',         'IPS 1440p 144Hz',           329.00),
  ('Wireless mouse',      'Optical sensor, 16k DPI',   45.50);
