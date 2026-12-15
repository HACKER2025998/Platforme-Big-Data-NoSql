# Déploiement Ansible

Ce répertoire prépare deux VM Ubuntu : `data` (MongoDB, Cassandra, Redis, Kafka)
et `app` (backend Java et frontend Nginx). Le playbook à lancer est `deploy.yml`.

## Préparer l'inventaire et la version

```bash
cp inventory.example.ini inventory.ini
# Modifier les adresses et l'utilisateur SSH dans inventory.ini.
# Adapter lab_subnet dans group_vars/all/main.yml.
# Créer une release dédiée à partir de releases/exemple.yml.
```

`inventory.ini` et les fichiers de mot de passe sont ignorés par Git. Le coffre
`group_vars/all/vault.yml` est chiffré et peut être versionné ; le modèle
`vault.example.yml` ne contient aucun secret. Vérifie le réseau de l'inventaire
et `lab_subnet` avant le premier déploiement pour conserver l'accès SSH.

## Secrets avec Ansible Vault

Les variables chiffrées attendues sont listées dans `vault.example.yml`. Pour un
nouvel environnement, le script génère des secrets de VM indépendants du `.env`
local et les chiffre directement depuis un flux en mémoire. Le coffre déjà
présent a conservé les mots de passe de la configuration précédente pour éviter
une rotation involontaire des accès aux bases.

```bash
python3 scripts/create-ansible-vault.py
```

Le script crée `group_vars/all/vault.yml` chiffré, commitable, et conserve le mot
de passe hors du dépôt dans `~/.ansible/vault-plateforme.pass` (permissions
`0600`). Sauvegarder ce mot de passe dans un gestionnaire sûr. Pour le runner CI,
installer une copie dans `/opt/temperature-secrets/vault-pass`.

## Installation et déploiement

```bash
ansible-galaxy collection install -r requirements.yml
ansible all -m ping
ansible-playbook deploy.yml \
  -e @../releases/exemple.yml \
  --vault-password-file ~/.ansible/vault-plateforme.pass
```

Remplacer `SHA_DU_COMMIT` par un SHA Git validé de 40 caractères. Le playbook configure Docker, UFW,
filtrage des ports publiés par Docker, les piles Compose et les contrôles de
santé. Les rapports JSON sont générés dans `../reports/`, dossier ignoré par Git.

## Rôles

| Rôle | Responsabilité |
|---|---|
| `common` | Paquets, fuseau, synchronisation NTP, utilisateur de déploiement, répertoire applicatif |
| `docker` | Dépôt officiel, moteur Docker, Compose v2, rotation des journaux |
| `firewall` | UFW et filtrage `DOCKER-USER` des ports publiés |
| `data_stack` | Déploiement Compose MongoDB, Cassandra, Redis et Kafka |
| `app_stack` | Déploiement des images backend Java et frontend Nginx |
| `validation` | Readiness backend, page web, API capteurs et rapport local |

UFW autorise SSH depuis `lab_subnet`; le filtrage Docker limite les ports data à
la VM app et le port web au réseau du laboratoire. Ajuster `lab_subnet` à
l'inventaire réel avant le premier déploiement. Kafka reste en PLAINTEXT et doit
rester sur un réseau privé isolé.
