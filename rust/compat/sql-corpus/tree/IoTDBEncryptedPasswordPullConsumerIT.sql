create user encrypted_user 'EncryptedUser@123'
grant read,write on root.** to user encrypted_user
drop user encrypted_user
