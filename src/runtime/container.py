"""Container bootstrap: persistent secrets and internal service addresses, never printed."""
import os
from pathlib import Path
import secrets
import sys
from urllib.parse import quote


def initialize_secrets(folder, encryption_key=""):
    from cryptography.fernet import Fernet
    folder = Path(folder)
    folder.mkdir(parents=True, exist_ok=True)
    values = {"mysql.password": secrets.token_urlsafe(36),
              "credentials.key": encryption_key or Fernet.generate_key().decode()}
    for name, value in values.items():
        target = folder / name
        try:
            fd = os.open(target, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644 if name == "mysql.password" else 0o600)
        except FileExistsError:
            if name == "credentials.key" and encryption_key and target.read_text().strip() != encryption_key:
                raise ValueError("Existing credential master key differs from configured key; refusing to overwrite")
            continue
        with os.fdopen(fd, "w") as handle:
            handle.write(value + "\n")
    Fernet((folder / "credentials.key").read_bytes().strip())


def environment(folder, current):
    result = dict(current)
    folder = Path(folder)
    result["USER_CREDENTIALS_ENCRYPTION_KEY"] = (folder / "credentials.key").read_text().strip()
    if result.get("INTERESTREAD_CONTAINER_DATABASE") == "true":
        password = (folder / "mysql.password").read_text().strip()
        user = quote(result.get("MYSQL_USER", "interestread"), safe="")
        database = quote(result.get("MYSQL_DATABASE", "interestread"), safe="")
        result["DATABASE_URL"] = f"mysql://{user}:{quote(password, safe='')}@mysql:3306/{database}"
    return result


def main():
    args = sys.argv[1:]
    folder = os.environ.get("INTERESTREAD_SECRETS_DIR", "/data/secrets")
    if args == ["init"]:
        initialize_secrets(folder, os.environ.get("USER_CREDENTIALS_ENCRYPTION_KEY", "").strip())
        return
    if not args:
        raise SystemExit("A container command is required")
    os.execvpe(args[0], args, environment(folder, os.environ))


if __name__ == "__main__":
    main()
