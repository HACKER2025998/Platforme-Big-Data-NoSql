#!/usr/bin/env python3
"""Convertit le .env local en variables Ansible Vault sans afficher les secrets."""
from __future__ import annotations

import json
import os
import secrets
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
ENV_FILE = ROOT / ".env"
VAULT_FILE = ROOT / "ansible/group_vars/all/vault.yml"
PASSWORD_FILE = ROOT / "ansible/.vault_pass"

KEYS = {
    "MONGO_ROOT_USERNAME": "vault_mongo_root_username",
    "MONGO_ROOT_PASSWORD": "vault_mongo_root_password",
    "MONGO_APP_USERNAME": "vault_mongo_app_username",
    "MONGO_APP_PASSWORD": "vault_mongo_app_password",
    "CASSANDRA_APP_PASSWORD": "vault_cassandra_app_password",
    "CASSANDRA_ADMIN_PASSWORD": "vault_cassandra_admin_password",
    "REDIS_PASSWORD": "vault_redis_password",
    "CURSOR_SECRET": "vault_cursor_secret",
}


def main() -> None:
    if not ENV_FILE.is_file():
        raise SystemExit(".env introuvable à la racine du dépôt.")
    if VAULT_FILE.exists() or PASSWORD_FILE.exists():
        raise SystemExit("Le coffre ou son mot de passe existe déjà ; refus de l'écraser.")

    values: dict[str, str] = {}
    for line in ENV_FILE.read_text(encoding="utf-8").splitlines():
        if line.strip() and not line.lstrip().startswith("#") and "=" in line:
            key, value = line.split("=", 1)
            values[key.strip()] = value.strip().strip('"').strip("'")

    missing = [key for key in KEYS if not values.get(key)]
    if missing:
        raise SystemExit("Variables absentes de .env : " + ", ".join(missing))

    VAULT_FILE.parent.mkdir(parents=True, exist_ok=True)
    password = secrets.token_urlsafe(48)
    PASSWORD_FILE.write_text(password + "\n", encoding="utf-8")
    os.chmod(PASSWORD_FILE, 0o600)

    plain = "---\n" + "".join(
        f"{vault_key}: {json.dumps(values[env_key])}\n"
        for env_key, vault_key in KEYS.items()
    )
    VAULT_FILE.write_text(plain, encoding="utf-8")
    os.chmod(VAULT_FILE, 0o600)
    try:
        subprocess.run(
            [
                "ansible-vault",
                "encrypt",
                "--vault-password-file",
                str(PASSWORD_FILE),
                str(VAULT_FILE),
            ],
            check=True,
            stdout=subprocess.DEVNULL,
        )
    except (OSError, subprocess.CalledProcessError):
        VAULT_FILE.unlink(missing_ok=True)
        PASSWORD_FILE.unlink(missing_ok=True)
        raise SystemExit("Échec du chiffrement du coffre ; aucun secret n'a été affiché.")

    print("Coffre Ansible chiffré créé dans ansible/group_vars/all/vault.yml.")
    print("Mot de passe local créé dans ansible/.vault_pass (non suivi par Git).")
    print("Sauvegardez ce mot de passe hors du dépôt avant de le supprimer.")


if __name__ == "__main__":
    main()
