CREATE OR REPLACE FUNCTION abi_uint(input BYTEA) RETURNS NUMERIC AS $$
DECLARE n NUMERIC := 0;
BEGIN
  FOR i IN 1..length(input) LOOP
    n := n * 256 + get_byte(input, i - 1);
  END LOOP;
  RETURN n;
END;
$$ LANGUAGE plpgsql IMMUTABLE STRICT;

-- The decoders below return NULL for data too short or malformed for the
-- type, so one bad log does not fail every query that decodes it.
CREATE OR REPLACE FUNCTION abi_int(input BYTEA) RETURNS NUMERIC AS $$
DECLARE
  n NUMERIC := 0;
  is_negative BOOLEAN;
BEGIN
  IF length(input) = 0 THEN
    RETURN NULL;
  END IF;
  is_negative := get_byte(input, 0) >= 128;
  FOR i IN 1..length(input) LOOP
    n := n * 256 + get_byte(input, i - 1);
  END LOOP;
  IF is_negative THEN
    n := n - power(2::NUMERIC, length(input) * 8);
  END IF;
  RETURN n;
END;
$$ LANGUAGE plpgsql IMMUTABLE STRICT;

CREATE OR REPLACE FUNCTION abi_address(input BYTEA) RETURNS BYTEA AS $$
BEGIN
  RETURN substring(input FROM 13 FOR 20);
END;
$$ LANGUAGE plpgsql IMMUTABLE STRICT;

CREATE OR REPLACE FUNCTION abi_bool(input BYTEA) RETURNS BOOLEAN AS $$
BEGIN
  IF length(input) = 0 THEN
    RETURN NULL;
  END IF;
  RETURN get_byte(input, length(input) - 1) != 0;
END;
$$ LANGUAGE plpgsql IMMUTABLE STRICT;

CREATE OR REPLACE FUNCTION abi_bytes(input BYTEA, offset_bytes INT DEFAULT 0) RETURNS BYTEA AS $$
DECLARE
  data_offset NUMERIC;
  data_length NUMERIC;
BEGIN
  -- Offset and length words must point inside the data.
  IF offset_bytes < 0 OR offset_bytes::BIGINT + 32 > length(input) THEN
    RETURN NULL;
  END IF;
  data_offset := abi_uint(substring(input FROM offset_bytes + 1 FOR 32));
  IF data_offset + 32 > length(input) THEN
    RETURN NULL;
  END IF;
  data_length := abi_uint(substring(input FROM data_offset::INT + 1 FOR 32));
  IF data_offset + 32 + data_length > length(input) THEN
    RETURN NULL;
  END IF;
  RETURN substring(input FROM data_offset::INT + 33 FOR data_length::INT);
END;
$$ LANGUAGE plpgsql IMMUTABLE STRICT;

CREATE OR REPLACE FUNCTION abi_string(input BYTEA, offset_bytes INT DEFAULT 0) RETURNS TEXT AS $$
BEGIN
  RETURN convert_from(abi_bytes(input, offset_bytes), 'UTF8');
EXCEPTION
  -- Not valid UTF-8 (or contains NUL)
  WHEN character_not_in_repertoire THEN
    RETURN NULL;
END;
$$ LANGUAGE plpgsql IMMUTABLE STRICT;

CREATE OR REPLACE FUNCTION format_address(input BYTEA) RETURNS TEXT AS $$
BEGIN
  RETURN '0x' || encode(input, 'hex');
END;
$$ LANGUAGE plpgsql IMMUTABLE STRICT;

CREATE OR REPLACE FUNCTION format_uint(input BYTEA) RETURNS TEXT AS $$
BEGIN
  RETURN abi_uint(input)::TEXT;
END;
$$ LANGUAGE plpgsql IMMUTABLE STRICT;
