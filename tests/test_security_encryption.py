
import tempfile
import unittest
from pathlib import Path

from cryptography.fernet import Fernet, InvalidToken


class TestSecurityEncryption(unittest.TestCase):

    def test_encrypt_and_decrypt_round_trip(self):
        original = b"SupplyChain360 confidential test data"
        cipher = Fernet(Fernet.generate_key())

        encrypted = cipher.encrypt(original)
        decrypted = cipher.decrypt(encrypted)

        self.assertNotEqual(encrypted, original)
        self.assertEqual(decrypted, original)

    def test_encrypted_content_is_not_plaintext(self):
        original = b"Sensitive supplier test record"
        cipher = Fernet(Fernet.generate_key())

        encrypted = cipher.encrypt(original)

        self.assertNotIn(original, encrypted)

    def test_wrong_key_cannot_decrypt(self):
        original = b"Restricted test information"

        encryption_cipher = Fernet(Fernet.generate_key())
        wrong_cipher = Fernet(Fernet.generate_key())

        encrypted = encryption_cipher.encrypt(original)

        with self.assertRaises(InvalidToken):
            wrong_cipher.decrypt(encrypted)

    def test_tampered_data_cannot_be_decrypted(self):
        cipher = Fernet(Fernet.generate_key())
        encrypted = cipher.encrypt(b"Original test content")

        tampered = encrypted[:-1] + (
            b"A" if encrypted[-1:] != b"A" else b"B"
        )

        with self.assertRaises(InvalidToken):
            cipher.decrypt(tampered)


if __name__ == "__main__":
    unittest.main(verbosity=2)
