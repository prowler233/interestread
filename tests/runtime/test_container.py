"""Container secrets survive repeated startup and never replace existing account keys."""
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch
from cryptography.fernet import Fernet
from src.runtime.container import environment, initialize_secrets


class ContainerTests(TestCase):
    def test_restart_keeps_generated_secrets_and_builds_internal_connections(self):
        with TemporaryDirectory() as folder:
            initialize_secrets(folder)
            original = {path.name: path.read_bytes() for path in Path(folder).iterdir()}
            initialize_secrets(folder)
            self.assertEqual(original, {path.name: path.read_bytes() for path in Path(folder).iterdir()})
            values = environment(folder, {"INTERESTREAD_CONTAINER_DATABASE": "true", "DATABASE_URL": "old"})
            self.assertIn("@mysql:3306/interestread", values["DATABASE_URL"])
            self.assertEqual(values["USER_CREDENTIALS_ENCRYPTION_KEY"], original["credentials.key"].decode().strip())
            self.assertEqual(os.stat(Path(folder) / "credentials.key").st_mode & 0o777, 0o600)

    def test_existing_master_key_is_preserved_and_conflicts_fail(self):
        with TemporaryDirectory() as folder:
            key = Fernet.generate_key().decode()
            initialize_secrets(folder, key)
            initialize_secrets(folder, key)
            with self.assertRaises(ValueError):
                initialize_secrets(folder, Fernet.generate_key().decode())
            self.assertEqual((Path(folder) / "credentials.key").read_text().strip(), key)

    def test_exec_commands_load_the_same_database_and_key_without_entrypoint(self):
        from src.db.settings import DatabaseSettings
        from src.accounts.credential_settings import CredentialSettings
        with TemporaryDirectory() as folder:
            initialize_secrets(folder)
            with patch.dict(os.environ, {"INTERESTREAD_CONTAINER_DATABASE": "true", "INTERESTREAD_SECRETS_DIR": folder,
                                         "DATABASE_URL": "mysql://old:old@localhost/old", "USER_CREDENTIALS_ENCRYPTION_KEY": ""}):
                self.assertEqual(DatabaseSettings(_env_file=None).sqlalchemy_url().host, "mysql")
                self.assertEqual(CredentialSettings(_env_file=None).encryption_key.get_secret_value(),
                                 (Path(folder) / "credentials.key").read_text().strip())
