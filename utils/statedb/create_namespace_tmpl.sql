/*
 * Copyright IBM Corp. All Rights Reserved.
 *
 * SPDX-License-Identifier: Apache-2.0
 */

/*
This SQL file is a template for creating a new namespace.
Go fills in the namespace ID and the function names.

Each namespace has a state table and three functions:
- Insert new keys with version 0. Fails for keys that already exist.
- Update existing keys with new values and versions.
- Validate read versions.
*/

CREATE TABLE IF NOT EXISTS ns_${NAMESPACE_ID}
(
    key     BYTEA                    NOT NULL PRIMARY KEY,
    value   BYTEA  DEFAULT NULL,
    version BIGINT DEFAULT 0::BIGINT NOT NULL CHECK (version >= 0)
)${SPLIT_INTO_TABLETS};

CREATE OR REPLACE FUNCTION ${INSERT_STATES_FUNCTION}(
    IN _keys BYTEA[],
    IN _values BYTEA[]
) RETURNS BYTEA[]
AS
$$
DECLARE
    violating BYTEA[];
BEGIN
    INSERT INTO ns_${NAMESPACE_ID} (key, value)
    SELECT k, v
    FROM unnest(_keys, _values) AS t(k, v);
    RETURN '{}';
EXCEPTION
    WHEN unique_violation THEN
        SELECT array_agg(t_existing.key)
        INTO violating
        FROM ns_${NAMESPACE_ID} t_existing
        WHERE t_existing.key = ANY (_keys);
        RETURN COALESCE(violating, '{}');
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE FUNCTION ${UPDATE_STATES_FUNCTION}(
    IN _keys BYTEA[],
    IN _values BYTEA[],
    IN _versions BIGINT[]
)
    RETURNS VOID
AS
$$
BEGIN
    UPDATE ns_${NAMESPACE_ID}
    SET value   = t.value,
        version = t.version
    FROM (SELECT *
          FROM unnest(_keys, _values, _versions) AS t(key, value, version)) AS t
    WHERE ns_${NAMESPACE_ID}.key = t.key;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE FUNCTION ${VALIDATE_READS_FUNCTION}(
    keys BYTEA[],
    versions BIGINT[]
) RETURNS INTEGER[]
AS
$$
DECLARE
    bad_indices INTEGER[];
BEGIN
    SELECT array_agg(expected.idx)
    INTO bad_indices
    FROM unnest(keys, versions) WITH ORDINALITY AS expected(key, version, idx)
             LEFT JOIN
         ns_${NAMESPACE_ID} actual ON actual.key = expected.key
    WHERE -- Followed are mismatch detected
       -- The key does not exist in the committed state but expected version is not null
        (actual.key IS NULL AND expected.version IS NOT NULL)
       OR -- The key exists in the committed state but expected version is null
        (actual.key is NOT NULL AND expected.version IS NULL)
       OR -- The committed version of a key is different from the expected version
        (actual.version IS DISTINCT FROM expected.version);

    RETURN COALESCE(bad_indices, '{}');
END;
$$ LANGUAGE plpgsql;
