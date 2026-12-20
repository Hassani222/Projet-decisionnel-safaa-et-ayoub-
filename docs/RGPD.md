# Conformité RGPD : BikeFlow

## Constat sur les données

| Donnée | Personnelle ? | Remarque |
|---|---|---|
| Flux GBFS (stations) | Non | état de stations, aucune personne |
| Météo | Non | |
| Trajets Citi Bike publics | Pas directement | pas d'identifiant d'usager ; **risque de ré-identification indirecte** (début, fin, stations et heures précises) → seuls des agrégats par station et par heure sont publiés |
| Abonnés (table synthétique du projet) | **Oui (fictive)** | nom, e-mail, année de naissance : fausses personnes, créées pour démontrer les mesures |

## Mesures mises en œuvre

| Principe RGPD | Mesure | Où |
|---|---|---|
| Minimisation (art. 5.1.c) | Silver ne garde ni nom, ni e-mail, ni année de naissance exacte (tranche d'âge) | `privacy.to_silver_subscribers` |
| Pseudonymisation (art. 4.5, 32) | clé SHA-256 salée (`PSEUDO_SALT` hors du code) | `privacy.pseudonymize_key` |
| Consentement / base légale | seules les personnes ayant `consent_analytics = true` entrent en Silver | idem |
| Limitation de la conservation (art. 5.1.e) | Bronze 30 j, quarantaine 14 j, Silver 365 j (configurable) | `jobs/retention.py`, `governance/catalog.yml` |
| Droit à l'effacement (art. 17) | suppression Bronze + Silver, `VACUUM` pour purger les anciennes versions, trace sans donnée personnelle | `jobs/gdpr_erase.py`, table `gold/erasure_log` |
| Anonymisation des agrégats | groupes de moins de k = 5 personnes supprimés | `privacy.suppress_small_groups` |
| Registre / transparence | catalogue (propriétaire, classification des colonnes, lignée, conservation) | `governance/catalog.yml`, `jobs/catalog.py` |
| Sécurité (art. 32) | comptes à moindre privilège, secrets dans `.env`, accès BI en lecture seule | `docker/postgres-init/01-init.sh` |
| Contrôle automatique | échec si une colonne « personnelle » apparaît en Silver/Gold | `jobs/catalog.py`, `tests/test_privacy_catalog.py` |

## Limites à assumer dans le rapport

* Une donnée **pseudonymisée reste une donnée personnelle** au sens du RGPD ; seule l'agrégation avec seuil approche l'anonymisation.
* Le seuil k = 5 réduit mais n'élimine pas le risque ; une analyse formelle (k-anonymat sur plusieurs attributs, confidentialité différentielle) n'est pas faite.
* L'effacement est démontré sur Delta Lake ; les sauvegardes, journaux et copies hors du lac ne sont pas couverts.
* Ceci est un projet pédagogique : ce document n'est pas un avis juridique.
