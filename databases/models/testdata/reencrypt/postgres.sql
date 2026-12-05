UPDATE sales.customers
SET name_encrypted = pgp_sym_encrypt(pgp_sym_decrypt(name_encrypted, 'KEY_SETTING_NAME'), 'KEY_VALUE')
WHERE name_encrypted IS NOT NULL;
