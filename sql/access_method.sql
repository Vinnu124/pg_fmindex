-- The index type itself. pgrx adds this to the generated pg_fmindex--<version>.sql.
CREATE FUNCTION fmindex_handler(internal) RETURNS index_am_handler
    AS 'MODULE_PATHNAME', 'fmindex_handler' LANGUAGE C STRICT;

CREATE ACCESS METHOD fmindex TYPE INDEX HANDLER fmindex_handler;
COMMENT ON ACCESS METHOD fmindex IS 'substring search for LIKE and ILIKE, and equality';

CREATE OPERATOR CLASS text_ops DEFAULT FOR TYPE text USING fmindex AS
    OPERATOR 1 ~~ (text, text),
    OPERATOR 2 ~~* (text, text),
    OPERATOR 3 = (text, text);
