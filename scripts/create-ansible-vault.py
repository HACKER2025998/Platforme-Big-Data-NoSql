#!/usr/bin/env python3
"""Génère des secrets indépendants du .env local et les chiffre directement."""
from __future__ import annotations

import os
import secrets
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
VAULT_FILE = ROOT / "ansible/group_vars/all/vault.yml"
PASSWORD_FILE = Path.home() / ".ansible/vault-plateforme.pass"
SECRET_NAMES = (
    "vault_mongo_root_password",
    "vault_mongo_app_password",
    "vault_cassandra_app_password",
    "vault_cassandra_admin_password",
    "vault_redis_password",
    "vault_cursor_secret",
)


def main() -> None:
    if VAULT_FILE.exists():
        raise SystemExit("Le coffre existe déjà ; refus de le remplacer.")

    PASSWORD_FILE.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    os.chmod(PASSWORD_FILE.parent, 0o700)
    if not PASSWORD_FILE.exists():
        descriptor = os.open(PASSWORD_FILE, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(descriptor, "w", encoding="utf-8") as stream:
            stream.write(secrets.token_urlsafe(32) + "\n")
    os.chmod(PASSWORD_FILE, 0o600)

    plaintext = "---\n" + "".join(
        f"{name}: {secrets.token_hex(24)}\n" for name in SECRET_NAMES
    )
    VAULT_FILE.parent.mkdir(parents=True, exist_ok=True)
    try:
        subprocess.run(
            [
                "ansible-vault",
                "encrypt",
                "--vault-password-file",
                str(PASSWORD_FILE),
                "--output",
                str(VAULT_FILE),
                "-",
            ],
            input=plaintext,
            text=True,
            check=True,
            stdout=subprocess.DEVNULL,
        )
    except (OSError, subprocess.CalledProcessError):
        VAULT_FILE.unlink(missing_ok=True)
        raise SystemExit("Échec de création du coffre ; aucun secret n'a été affiché.")
    os.chmod(VAULT_FILE, 0o600)
    print("Coffre Ansible chiffré créé dans ansible/group_vars/all/vault.yml.")
    print("Mot de passe hors dépôt : ~/.ansible/vault-plateforme.pass (mode 0600).")
    print("Conserve une sauvegarde sûre de ce mot de passe : il ne peut pas être récupéré.")


if __name__ == "__main__":
    main()
