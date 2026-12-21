/***************************************************************
    *  CROUStillantData - backfill_401_403.sql
    *  Created by: CROUStillant Développement
    *  Description: Rattrapage unique des codes 401 et 403, ajoutes apres
    *  coup a stats_counters (BREAKDOWN_401/403) et stats_daily
    *  (STATUS_401/403). A executer UNE SEULE FOIS, apres la migration de
    *  schema.sql et le deploiement de stats_aggregator.py.
    *
    *  - stats_counters : compte les requetes deja traitees par
    *    StatsAggregator (created_at <= watermark). Les suivantes sont
    *    ajoutees par l'agregateur : pas de double comptage. La ligne de
    *    stats_counters est verrouillee d'abord, pour attendre une eventuelle
    *    fenetre en cours de traitement et lire un watermark a jour.
    *  - stats_daily : renseigne les jours figes encore entierement couverts
    *    par requests_logs. Les jours des partitions deja archivees restent
    *    NULL (inconnus), comme pour les autres colonnes ajoutees apres coup.
    *
    *  Limite : les compteurs cumulatifs ignorent les 401/403 des partitions
    *  deja archivees (requests_logs ne les contient plus).
***************************************************************/

BEGIN;

SELECT 1 FROM stats_counters WHERE id = 1 FOR UPDATE;

UPDATE stats_counters SET
    breakdown_401 = agg.status_401,
    breakdown_403 = agg.status_403
FROM (
    SELECT
        COUNT(*) FILTER (WHERE ratelimit_limit >= 0 AND status = 401) AS status_401,
        COUNT(*) FILTER (WHERE ratelimit_limit >= 0 AND status = 403) AS status_403
    FROM requests_logs
    WHERE created_at <= (SELECT last_processed_at FROM stats_watermark WHERE id = 1)
) AS agg
WHERE stats_counters.id = 1;

-- Premier jour entierement couvert par requests_logs (le jour de la plus
-- ancienne ligne n'est complet que si elle tombe a minuit pile)
UPDATE stats_daily d SET
    status_401 = agg.status_401,
    status_403 = agg.status_403
FROM (
    SELECT
        created_at::date AS day,
        COUNT(*) FILTER (WHERE status = 401) AS status_401,
        COUNT(*) FILTER (WHERE status = 403) AS status_403
    FROM requests_logs
    WHERE ratelimit_limit >= 0
      AND created_at >= (
          SELECT CASE WHEN MIN(created_at) = MIN(created_at)::date THEN MIN(created_at)::date ELSE MIN(created_at)::date + 1 END
          FROM requests_logs
      )
      AND created_at < CURRENT_DATE
    GROUP BY 1
) AS agg
WHERE d.day = agg.day
  AND d.status_401 IS NULL;

COMMIT;
