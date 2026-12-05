SET @dxlib_old_key = 'KEY_SETTING_NAME';
SET @dxlib_new_key = 'KEY_VALUE';
SET @dxlib_new_salt = 'SALT_VALUE';
UPDATE `sales.customers`
SET name_hash = SHA2(CONCAT(@dxlib_new_salt, AES_DECRYPT(name_encrypted, @dxlib_old_key)), 256),
    name_encrypted = AES_ENCRYPT(AES_DECRYPT(name_encrypted, @dxlib_old_key), @dxlib_new_key)
WHERE AES_DECRYPT(name_encrypted, @dxlib_old_key) IS NOT NULL;
