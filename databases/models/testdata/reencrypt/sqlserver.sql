DECLARE @dxlib_old_key VARCHAR(8000) = 'KEY_SETTING_NAME';
DECLARE @dxlib_new_key NVARCHAR(MAX) = N'KEY_VALUE';
DECLARE @dxlib_new_salt NVARCHAR(MAX) = N'SALT_VALUE';
UPDATE sales.customers
SET name_encrypted = ENCRYPTBYPASSPHRASE(@dxlib_new_key,
        CAST(DECRYPTBYPASSPHRASE(@dxlib_old_key, name_encrypted) AS NVARCHAR(MAX))),
    name_hash = HASHBYTES('SHA2_256', CONCAT(@dxlib_new_salt,
        CAST(DECRYPTBYPASSPHRASE(@dxlib_old_key, name_encrypted) AS NVARCHAR(MAX))))
WHERE DECRYPTBYPASSPHRASE(@dxlib_old_key, name_encrypted) IS NOT NULL;
