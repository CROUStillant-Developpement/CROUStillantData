from datetime import datetime, timedelta

from asyncpg import Connection, connect

# Résumé quotidien conservé sur la base distante à la place des lignes
# purgées. Aucune donnée personnelle : ni IP hachée, ni en-têtes, ni clé, ni
# path concret (un path porte des codes de restaurant et des dates, sa
# cardinalité exploserait). On ne garde que des dimensions à faible
# cardinalité, suffisantes pour retrouver les volumes d'une période passée.
_CREATE_DAILY_TABLE_SQL = """
    CREATE TABLE IF NOT EXISTS requests_logs_archive_daily(
        day DATE NOT NULL,
        status SMALLINT NOT NULL,
        method VARCHAR(500) NOT NULL,
        api_version VARCHAR(50) NOT NULL,
        with_key BOOLEAN NOT NULL,
        requests BIGINT NOT NULL,
        sum_process_time BIGINT NOT NULL,
        PRIMARY KEY (day, status, method, api_version, with_key)
    );
"""

# Agrège puis supprime les lignes d'un intervalle, dans la même instruction
# et donc la même transaction : soit les compteurs sont ajoutés ET les lignes
# supprimées, soit rien ne bouge. Une exécution interrompue ne peut donc ni
# perdre de compteurs ni compter deux fois les mêmes lignes.
#
# ON CONFLICT ... DO UPDATE additionne : un jour à cheval sur deux
# exécutions (la borne `cutoff` avance en cours de journée) voit sa seconde
# moitié s'ajouter à la première.
_ROLLUP_AND_DELETE_SQL = """
    WITH purged AS (
        DELETE FROM requests_logs_archive
        WHERE created_at >= $1 AND created_at < $2
        RETURNING created_at, status, method, api_version, key, process_time
    ), rolled_up AS (
        INSERT INTO requests_logs_archive_daily AS d (
            day, status, method, api_version, with_key, requests, sum_process_time
        )
        SELECT
            created_at::date,
            status,
            method,
            api_version,
            key IS NOT NULL,
            COUNT(*),
            COALESCE(SUM(process_time), 0)
        FROM purged
        GROUP BY 1, 2, 3, 4, 5
        ON CONFLICT (day, status, method, api_version, with_key) DO UPDATE SET
            requests = d.requests + EXCLUDED.requests,
            sum_process_time = d.sum_process_time + EXCLUDED.sum_process_time
    )
    -- Compté sur `purged` et non sur un RETURNING de l'INSERT : en cas de
    -- conflit, celui-ci renverrait le total cumulé, pas les lignes du jour.
    -- PostgreSQL exécute `rolled_up` même s'il n'est pas référencé ici.
    SELECT COUNT(*)::bigint AS purged FROM purged
"""


class Purger:
    """
    Supprime de la base distante les lignes de requests_logs_archive plus
    vieilles que PURGE_RETENTION_MONTHS (12 par défaut), en conservant leurs
    compteurs dans requests_logs_archive_daily.

    C'est ce qui rend vraie la durée de conservation annoncée dans la
    politique de confidentialité du site (journaux supprimés un an après leur
    enregistrement) : sans cette purge, l'archive grossissait indéfiniment.

    Les statistiques de la base principale (stats_counters, stats_hourly,
    stats_daily, ...) ne sont pas concernées : elles sont figées par
    StatsAggregator avant même l'archivage (voir archiver.py).

    Travaille jour par jour : une transaction par journée purgée borne la
    taille de chaque DELETE et permet de reprendre où l'on s'est arrêté.
    """

    def __init__(self, archive_connection: dict, retention_months: int) -> None:
        """
        Constructeur de la classe Purger.

        :param archive_connection: Paramètres de connexion à la base distante
            (host, port, database, user, password)
        :type archive_connection: dict
        :param retention_months: Nombre de mois de journaux à conserver
        :type retention_months: int
        """
        if retention_months < 1:
            raise ValueError("PURGE_RETENTION_MONTHS doit être supérieur ou égal à 1.")

        self.archive_connection = archive_connection
        self.retention_months = retention_months

    async def run(self) -> None:
        """
        Fonction principale : purge toutes les journées antérieures à la
        limite de conservation.
        """
        connection: Connection = await connect(**self.archive_connection)
        try:
            # La table d'archive est créée par Archiver ; si elle n'existe pas
            # encore (première exécution à vide), il n'y a rien à purger.
            if not await connection.fetchval(
                "SELECT to_regclass('requests_logs_archive') IS NOT NULL"
            ):
                print("Purger: table requests_logs_archive absente, rien à purger.")
                return

            await connection.execute(_CREATE_DAILY_TABLE_SQL)

            cutoff: datetime = await connection.fetchval(
                "SELECT LOCALTIMESTAMP - MAKE_INTERVAL(months => $1::int)",
                self.retention_months,
            )

            total = 0
            days = 0
            while True:
                oldest: datetime | None = await connection.fetchval(
                    "SELECT MIN(created_at) FROM requests_logs_archive"
                )
                if oldest is None or oldest >= cutoff:
                    break

                day_start = oldest.replace(hour=0, minute=0, second=0, microsecond=0)
                day_end = min(day_start + timedelta(days=1), cutoff)

                async with connection.transaction():
                    purged: int = await connection.fetchval(
                        _ROLLUP_AND_DELETE_SQL, day_start, day_end
                    )

                total += purged
                days += 1

            if days:
                print(
                    f"Purger: {total} lignes antérieures au {cutoff:%Y-%m-%d %H:%M} "
                    f"supprimées sur {days} jour(s), compteurs conservés dans "
                    f"requests_logs_archive_daily."
                )
            else:
                print("Purger: aucune ligne à purger.")
        finally:
            await connection.close()
