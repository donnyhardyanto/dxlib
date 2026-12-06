UPDATE sales.customers
SET name_hash = DBMS_CRYPTO.HASH(UTL_RAW.CAST_TO_RAW('SALT_VALUE' || UTL_RAW.CAST_TO_VARCHAR2(name_encrypted)), 4)
WHERE name_encrypted IS NOT NULL
  AND DBMS_LOB.SUBSTR(name_encrypted, 5, 1) <> HEXTORAW('FF44584531');
