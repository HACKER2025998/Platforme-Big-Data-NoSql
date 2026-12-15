# Déploiement Ansible

Ce répertoire prépare deux VM Ubuntu : `data` (MongoDB, Cassandra, Redis, Kafka)
et `app` (backend Java et frontend Nginx). Le playbook à lancer est `deploy.yml`.

## Préparer l'inventaire et la version

```bash
cp inventory.example.ini inventory.ini
# Modifier les adresses et l'utilisateur SSH dans inventory.ini.
# Adapter les plages autorisées dans group_vars/all/main.yml.
# Remplacer les références d'image dans releases/exemple.yml par les SHA validés.
```

`inventory.ini` et les secrets locaux sont ignorés par Git. L'exemple d'inventaire
du dépôt utilise un réseau privé de laboratoire : vérifiez vos adresses avant
d'activer UFW, en particulier `firewall_ssh_allowed_cidrs` pour ne pas perdre
l'accès SSH.

## Secrets avec Ansible Vault

Les variables chiffrées attendues sont listées dans `vault.example.yml`. Si le
projet possède déjà un `.env` local, le convertir une fois en coffre Ansible :

```bash
python3 scripts/env-to-ansible-vault.py
```

Le script crée `group_vars/all/vault.yml` chiffré, ainsi qu'un mot de passe local
`ansible/.vault_pass` en permissions `0600`. Ces deux fichiers sont ignorés par
Git. Conserver le mot de passe hors du dépôt et en faire une sauvegarde sûre.
Pour un nouveau poste, créer le coffre avec `ansible-vault create
group_vars/all/vault.yml` et protéger son mot de passe hors du dépôt.

Sans coffre local, le playbook conserve la compatibilité avec le `.env` privé à
la racine, notamment pour le workflow de déploiement existant. Dans ce cas, il
copie ce fichier vers les VM avec le mode `0600`.

## Installation et déploiement

```bash
ansible-galaxy collection install -r requirements.yml
ansible all -m ping
ansible-playbook deploy.yml --vault-password-file .vault_pass
```

Sans coffre Vault local, omettre `--vault-password-file`. Les deux variables
d'image sont lues depuis `../releases/exemple.yml`; les tags doivent être un SHA Git
de 40 caractères ou un digest `@sha256:`. Le playbook configure Docker, UFW,
filtrage des ports publiés par Docker, les piles Compose et les contrôles de
santé. Les rapports sont générés dans `reports/`, dossier ignoré par Git.

## Rôles

| Rôle | Responsabilité |
|---|---|
| `common` | Paquets, fuseau, synchronisation NTP, utilisateur de déploiement, répertoire applicatif |
| `docker` | Dépôt officiel, moteur Docker, Compose v2, rotation des journaux |
| `firewall` | UFW et filtrage `DOCKER-USER` des ports publiés |
| `data_stack` | Déploiement Compose MongoDB, Cassandra, Redis et Kafka |
| `app_stack` | Déploiement des images backend Java et frontend Nginx |
| `validation` | Readiness backend, page web, API capteurs et rapport local |

UFW autorise SSH depuis `firewall_ssh_allowed_cidrs`; le filtrage Docker limite
les ports data à la VM app et le port web au réseau défini dans
`firewall_web_allowed_cidrs`. Ajuster ces plages au réseau réel avant le premier
déploiement. Kafka reste en PLAINTEXT et doit rester sur un réseau privé isolé.
